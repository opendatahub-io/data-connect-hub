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
	"errors"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	configv1 "github.com/openshift/api/config/v1"
	toml "github.com/pelletier/go-toml/v2"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

const (
	testCustomConnectorEntryName = "my-connector"
	testCustomConnectorEntryImg  = "example.com/my-connector:1"
	testCustomConnectorTag       = "custom"
	testCustomConnectorProvider  = "foodb-v2"
	testAppLabel                 = "app"
)

// mockFlightServiceClient captures RegisterFlightService calls so tests can
// assert the registrations the controller issues.
type mockFlightServiceClient struct {
	registrations []FlightServiceRegistration
	deletions     []string
	registerFn    func(ctx context.Context, tenantID string, fs FlightServiceRegistration) error
}

func (m *mockFlightServiceClient) RegisterFlightService(ctx context.Context, tenantID string, fs FlightServiceRegistration) error {
	if m.registerFn != nil {
		if err := m.registerFn(ctx, tenantID, fs); err != nil {
			return err
		}
	}
	m.registrations = append(m.registrations, fs)
	return nil
}

func (m *mockFlightServiceClient) registered(name string) *FlightServiceRegistration {
	for i := range m.registrations {
		if m.registrations[i].Name == name {
			fs := m.registrations[i]
			return &fs
		}
	}
	return nil
}

func (m *mockFlightServiceClient) DeleteFlightService(_ context.Context, _, name string) error {
	m.deletions = append(m.deletions, name)
	return nil
}

type rejectTLSProfileReadClient struct {
	client.Client
	apiServerReads int
}

func (c *rejectTLSProfileReadClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*configv1.APIServer); ok {
		c.apiServerReads++
		return errors.New("unexpected APIServer TLS profile read")
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

type rejectCustomConnectorDeploymentPatchClient struct {
	client.Client
	deploymentName string
}

func (c *rejectCustomConnectorDeploymentPatchClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	deployment, ok := obj.(*unstructured.Unstructured)
	if ok && deployment.GetKind() == kindDeployment && deployment.GetName() == c.deploymentName {
		return errors.New("injected custom connector deployment apply failure")
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

var _ = Describe("DataConnectService Controller custom connectors", func() {
	const (
		crName        = "default-dataconnectservice"
		testNamespace = "default"
		testRestImage = "quay.io/opendatahub/odh-data-connect-hub-rest:odh-stable"

		// Kustomize adds this prefix to all resource names.
		np = "dch-"

		entryName    = testCustomConnectorEntryName
		entryImage   = "quay.io/example/my-connector:v1.2.3"
		instanceName = crName + "-" + entryName

		entryName2    = "my-connector-2"
		instanceName2 = crName + "-" + entryName2
	)

	ctx := context.Background()

	crKey := types.NamespacedName{Name: crName, Namespace: testNamespace}

	manifestsPath := filepath.Join("..", "..", "..", "config")

	newReconciler := func(flightClient FlightServiceClient) *DataConnectServiceReconciler {
		return &DataConnectServiceReconciler{
			Client:                   k8sClient,
			Scheme:                   k8sClient.Scheme(),
			ManifestsPath:            manifestsPath,
			RestImage:                testRestImage,
			FlightImage:              "quay.io/opendatahub/odh-data-connect-hub-flight:odh-stable",
			KubeRbacProxyImage:       "quay.io/opendatahub/odh-kube-rbac-proxy:odh-stable",
			ControllerNamespace:      "controller-ns",
			ControllerServiceAccount: "test-controller",
			FlightServiceClient:      flightClient,
		}
	}

	customEntry := func() dchv1alpha1.CustomConnector {
		return dchv1alpha1.CustomConnector{
			Name:  entryName,
			Image: entryImage,
			ConnectionType: &dchv1alpha1.CustomConnectionType{
				Label:       ptr.To("My Connector"),
				Description: ptr.To("A custom connector"),
				CredentialsFields: []dchv1alpha1.CredentialsField{
					{
						Name:     "HOST",
						Label:    "Host",
						Required: true,
						Type:     testFieldType,
					},
				},
				Tags: []string{testCustomConnectorTag},
			},
		}
	}

	createDatabaseSecret := func() {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      nameDatabaseConfig,
				Namespace: testNamespace,
			},
			StringData: map[string]string{
				nameSecretConfigTOML: "[database]\nurl = \"postgresql://dch:testpass@postgres:5432/dataconnecthub\"\n",
			},
		}
		Expect(k8sClient.Create(ctx, secret)).To(Succeed())
	}

	createCR := func(entries ...dchv1alpha1.CustomConnector) {
		createDatabaseSecret()
		cr := &dchv1alpha1.DataConnectService{
			ObjectMeta: metav1.ObjectMeta{Name: crName, Namespace: testNamespace},
			Spec: dchv1alpha1.DataConnectServiceSpec{
				CustomConnectors: entries,
			},
		}
		Expect(k8sClient.Create(ctx, cr)).To(Succeed())
	}

	deleteCR := func() {
		cr := &dchv1alpha1.DataConnectService{}
		if err := k8sClient.Get(ctx, crKey, cr); err != nil {
			return
		}
		if controllerutil.ContainsFinalizer(cr, finalizerName) {
			controllerutil.RemoveFinalizer(cr, finalizerName)
			_ = k8sClient.Update(ctx, cr)
		}
		_ = k8sClient.Delete(ctx, cr)
	}

	cleanupCustomConnectorResources := func() {
		_ = k8sClient.Delete(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: applicationClaimName}})
		var idcts dchv1alpha1.InitDataConnectionTypeList
		if err := k8sClient.List(ctx, &idcts, client.InNamespace(testNamespace)); err == nil {
			for i := range idcts.Items {
				_ = k8sClient.Delete(ctx, &idcts.Items[i])
			}
		}
		for _, name := range []string{
			np + nameRestService,
			np + crName + "-flight",
			np + instanceName,
			np + instanceName + "-config",
			np + instanceName + "-sa",
			np + instanceName2,
			np + instanceName2 + "-config",
			np + instanceName2 + "-sa",
		} {
			_ = k8sClient.Delete(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}})
			_ = k8sClient.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}})
			_ = k8sClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}})
			_ = k8sClient.Delete(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}})
			_ = k8sClient.Delete(ctx, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}})
		}
		for _, name := range []string{
			np + nameRestService + "-config",
			np + crName + "-flight" + "-config",
			np + nameRestService + "-kube-rbac-proxy-config",
			np + "params",
		} {
			_ = k8sClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}})
		}
		_ = k8sClient.Delete(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: np + nameDataConnectHub + "-sa", Namespace: testNamespace}})
		_ = k8sClient.Delete(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: np + crName + "-flight" + "-sa", Namespace: testNamespace}})
		_ = k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: nameDatabaseConfig, Namespace: testNamespace}})
		_ = k8sClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: platformConfigName, Namespace: testNamespace}})
		for _, name := range []string{
			np + "kube-rbac-proxy-auth-review",
			np + crName + "-flight" + "-auth-delegator",
			np + instanceName + "-auth-delegator",
			np + instanceName2 + "-auth-delegator",
		} {
			_ = k8sClient.Delete(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}})
		}
		_ = k8sClient.Delete(ctx, &dchv1alpha1.InitDataConnectionType{ObjectMeta: metav1.ObjectMeta{Name: instanceName, Namespace: testNamespace}})
	}

	simulateDeploymentReady := func(name string) {
		deploy := &appsv1.Deployment{}
		ExpectWithOffset(1, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, deploy)).To(Succeed())
		deploy.Status.Replicas = *deploy.Spec.Replicas
		deploy.Status.ReadyReplicas = *deploy.Spec.Replicas
		deploy.Status.AvailableReplicas = *deploy.Spec.Replicas
		deploy.Status.UpdatedReplicas = *deploy.Spec.Replicas
		deploy.Status.ObservedGeneration = deploy.Generation
		ExpectWithOffset(1, k8sClient.Status().Update(ctx, deploy)).To(Succeed())
	}

	reconcileUntilReady := func(r *DataConnectServiceReconciler) {
		req := reconcile.Request{NamespacedName: crKey}

		for range 10 {
			_, err := r.Reconcile(ctx, req)
			ExpectWithOffset(1, err).NotTo(HaveOccurred())

			cr := &dchv1alpha1.DataConnectService{}
			ExpectWithOffset(1, k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			if cr.Status.Phase == conditionTypeReady {
				return
			}

			for _, name := range []string{np + nameRestService, np + crName + "-flight", np + instanceName} {
				deploy := &appsv1.Deployment{}
				if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, deploy); err == nil {
					simulateDeploymentReady(name)
				}
			}
		}

		cr := &dchv1alpha1.DataConnectService{}
		ExpectWithOffset(1, k8sClient.Get(ctx, crKey, cr)).To(Succeed())
		ExpectWithOffset(1, cr.Status.Phase).To(Equal(conditionTypeReady))
	}

	Context("When no custom connectors are configured", func() {
		BeforeEach(func() {
			createCR()
		})

		AfterEach(func() {
			instance := np + customConnectorResourceName(crName, "removed-connector")
			_ = k8sClient.Delete(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: instance, Namespace: testNamespace}})
			_ = k8sClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: instance + "-config", Namespace: testNamespace}})
			_ = k8sClient.Delete(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: instance + "-sa", Namespace: testNamespace}})
			cleanupCustomConnectorResources()
			deleteCR()
		})

		It("skips the TLS profile read and still removes stale connector resources", func() {
			const removedEntry = "removed-connector"
			instance := customConnectorResourceName(crName, removedEntry)
			labels := map[string]string{labelCustomConnector: removedEntry}
			deployment := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: np + instance, Namespace: testNamespace, Labels: labels},
				Spec: appsv1.DeploymentSpec{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": instance}},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": instance}},
						Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: nameFlightServiceContainer, Image: entryImage}}},
					},
				},
			}
			Expect(k8sClient.Create(ctx, deployment)).To(Succeed())
			Expect(k8sClient.Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: np + instance + "-config", Namespace: testNamespace, Labels: labels},
			})).To(Succeed())
			Expect(k8sClient.Create(ctx, &corev1.ServiceAccount{
				ObjectMeta: metav1.ObjectMeta{Name: np + instance + "-sa", Namespace: testNamespace, Labels: labels},
			})).To(Succeed())

			mock := &mockFlightServiceClient{}
			r := newReconciler(mock)
			guardedClient := &rejectTLSProfileReadClient{Client: k8sClient}
			r.Client = guardedClient

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			reconciled, err := r.reconcileCustomConnectors(ctx, cr, &platformConfig{})
			Expect(err).NotTo(HaveOccurred())
			Expect(reconciled).To(BeEmpty())
			Expect(guardedClient.apiServerReads).To(Equal(0))
			Expect(mock.deletions).To(ContainElement(instance))

			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: np + instance, Namespace: testNamespace}, &appsv1.Deployment{}))).To(BeTrue())
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: np + instance + "-config", Namespace: testNamespace}, &corev1.ConfigMap{}))).To(BeTrue())
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: np + instance + "-sa", Namespace: testNamespace}, &corev1.ServiceAccount{}))).To(BeTrue())
		})
	})

	Context("When reconciling with a custom connector", func() {
		BeforeEach(func() {
			createCR(customEntry())
		})

		AfterEach(func() {
			cleanupCustomConnectorResources()
			deleteCR()
		})

		It("should create the custom connector flight deployment with the entry image", func() {
			reconcileUntilReady(newReconciler(nil))

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, deploy)).To(Succeed())
			Expect(deploy.Spec.Template.Spec.Containers).NotTo(BeEmpty())
			Expect(deploy.Spec.Template.Spec.Containers[0].Image).To(Equal(entryImage))
			Expect(deploy.Spec.Template.Spec.Containers[0].Name).To(Equal(nameFlightServiceContainer))
			Expect(deploy.Labels).To(HaveKeyWithValue(labelCustomConnector, entryName))
			Expect(deploy.Labels).To(HaveKeyWithValue(labelManagedBy, managedByDCHService))
		})

		It("should create the custom connector service, config map, service account, network policy and role binding", func() {
			reconcileUntilReady(newReconciler(nil))

			svc := &corev1.Service{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, svc)).To(Succeed())
			Expect(svc.Spec.Ports[0].Port).To(Equal(int32(8443)))
			Expect(svc.Labels).To(HaveKeyWithValue(labelCustomConnector, entryName))

			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-config", Namespace: testNamespace}, cm)).To(Succeed())

			sa := &corev1.ServiceAccount{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-sa", Namespace: testNamespace}, sa)).To(Succeed())

			policy := &networkingv1.NetworkPolicy{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, policy)).To(Succeed())

			crb := &rbacv1.ClusterRoleBinding{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-auth-delegator"}, crb)).To(Succeed())
			Expect(crb.RoleRef.Name).To(Equal("system:auth-delegator"))
			Expect(crb.Subjects).To(HaveLen(1))
			Expect(crb.Subjects[0].Kind).To(Equal(kindServiceAccount))
			Expect(crb.Subjects[0].Name).To(Equal(np + instanceName + "-sa"))
			Expect(crb.Subjects[0].Namespace).To(Equal(testNamespace))
		})

		It("should admit the default Flight service in the custom connector NetworkPolicy", func() {
			reconcileUntilReady(newReconciler(nil))

			policy := &networkingv1.NetworkPolicy{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, policy)).To(Succeed())

			var rule *networkingv1.NetworkPolicyIngressRule
			for i := range policy.Spec.Ingress {
				r := policy.Spec.Ingress[i]
				if len(r.From) == 1 && r.From[0].PodSelector != nil && r.From[0].NamespaceSelector != nil &&
					r.From[0].PodSelector.MatchLabels[labelAppName] == flightServiceResourceName(crName) {
					rule = &policy.Spec.Ingress[i]
					break
				}
			}
			Expect(rule).NotTo(BeNil(), "expected an ingress rule admitting the default Flight service pods")
			Expect(rule.From[0].NamespaceSelector.MatchLabels).To(HaveKeyWithValue("kubernetes.io/metadata.name", testNamespace))
			Expect(rule.Ports).To(HaveLen(1))
			Expect(rule.Ports[0].Protocol).NotTo(BeNil())
			Expect(*rule.Ports[0].Protocol).To(Equal(corev1.ProtocolTCP))
			Expect(rule.Ports[0].Port.IntVal).To(Equal(int32(8443)))
		})

		It("should render the custom connector config with discovery, tenant and connector defaults", func() {
			reconcileUntilReady(newReconciler(nil))

			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-config", Namespace: testNamespace}, cm)).To(Succeed())
			var cfg map[string]any
			Expect(toml.Unmarshal([]byte(cm.Data["config.toml"]), &cfg)).To(Succeed())

			global, ok := cfg["global-connection-types"].(map[string]any)
			Expect(ok).To(BeTrue(), "expected [global-connection-types] section in custom connector config")
			Expect(global["tenant-ids"]).To(Equal([]any{testNamespace}))

			auth, ok := cfg["auth"].(map[string]any)
			Expect(ok).To(BeTrue(), "expected [auth] section in custom connector config")
			// The REST service reaches the custom connector without a token,
			// so readiness must be available unauthenticated, and the
			// forwarded-identity trust must never be configured here.
			Expect(auth["allow_unauthenticated_readiness"]).To(BeTrue())
			Expect(auth).NotTo(HaveKey("trusted_rest_principal"))

			connectors, ok := cfg["connectors"].(map[string]any)
			Expect(ok).To(BeTrue(), "expected [connectors] section in custom connector config")
			def, ok := connectors["default"].(map[string]any)
			Expect(ok).To(BeTrue(), "expected [connectors.default] section in custom connector config")
			Expect(def["enabled"]).To(BeTrue())
		})

		It("should apply connector overrides to the custom connector config", func() {
			disabled := false
			entry := customEntry()
			entry.ServiceConfig = &dchv1alpha1.CustomConnectorServiceConfig{
				Connectors: []dchv1alpha1.ConnectorConfig{{Name: "postgres", Enabled: &disabled}},
			}
			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			cr.Spec.CustomConnectors = []dchv1alpha1.CustomConnector{entry}
			Expect(k8sClient.Update(ctx, cr)).To(Succeed())

			reconcileUntilReady(newReconciler(nil))

			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-config", Namespace: testNamespace}, cm)).To(Succeed())
			var cfg map[string]any
			Expect(toml.Unmarshal([]byte(cm.Data["config.toml"]), &cfg)).To(Succeed())
			connectors := cfg["connectors"].(map[string]any)
			postgres := connectors["postgres"].(map[string]any)
			Expect(postgres["enabled"]).To(BeFalse())
		})

		It("should apply serviceConfig resources, imagePullPolicy and connector settings to the custom connector deployment", func() {
			entry := customEntry()
			entry.ServiceConfig = &dchv1alpha1.CustomConnectorServiceConfig{
				Replicas:        ptr.To(int32(2)),
				ImagePullPolicy: ptr.To(corev1.PullIfNotPresent),
				Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("200m"),
						corev1.ResourceMemory: resource.MustParse("256Mi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("512Mi"),
					},
				},
				Connectors: []dchv1alpha1.ConnectorConfig{
					{
						Name:              "postgres",
						Enabled:           ptr.To(true),
						ConnectionTimeout: &metav1.Duration{Duration: 5 * time.Second},
						RequestTimeout:    &metav1.Duration{},
						ReadTimeout:       &metav1.Duration{Duration: time.Minute},
					},
					{
						Name:                   "uri",
						Enabled:                ptr.To(true),
						MaxBinaryResponseBytes: ptr.To(int64(1073741824)),
						AllowedOrigins:         []string{"https://example.com"},
					},
				},
			}
			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			cr.Spec.CustomConnectors = []dchv1alpha1.CustomConnector{entry}
			Expect(k8sClient.Update(ctx, cr)).To(Succeed())

			reconcileUntilReady(newReconciler(nil))

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, deploy)).To(Succeed())
			Expect(deploy.Spec.Replicas).NotTo(BeNil())
			Expect(*deploy.Spec.Replicas).To(Equal(int32(2)))
			Expect(deploy.Spec.Template.Spec.Containers).NotTo(BeEmpty())
			container := deploy.Spec.Template.Spec.Containers[0]
			Expect(container.ImagePullPolicy).To(Equal(corev1.PullIfNotPresent))
			Expect(container.Resources.Requests.Cpu().String()).To(Equal("200m"))
			Expect(container.Resources.Requests.Memory().String()).To(Equal("256Mi"))
			Expect(container.Resources.Limits.Cpu().String()).To(Equal("1"))
			Expect(container.Resources.Limits.Memory().String()).To(Equal("512Mi"))

			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-config", Namespace: testNamespace}, cm)).To(Succeed())
			var cfg map[string]any
			Expect(toml.Unmarshal([]byte(cm.Data["config.toml"]), &cfg)).To(Succeed())
			connectors := cfg["connectors"].(map[string]any)

			postgres := connectors["postgres"].(map[string]any)
			Expect(postgres["enabled"]).To(BeTrue())
			Expect(postgres["connection_timeout_secs"]).To(Equal(int64(5)))
			Expect(postgres["request_timeout_secs"]).To(Equal(int64(0)))
			Expect(postgres["read_timeout_secs"]).To(Equal(int64(60)))

			uri := connectors["uri"].(map[string]any)
			Expect(uri["enabled"]).To(BeTrue())
			Expect(uri["max_binary_response_bytes"]).To(Equal(int64(1073741824)))
			Expect(uri["allowed_origins"]).To(Equal([]any{"https://example.com"}))
		})

		It("should render the URI allow-all escape hatch for a custom connector", func() {
			entry := customEntry()
			entry.ServiceConfig = &dchv1alpha1.CustomConnectorServiceConfig{
				Connectors: []dchv1alpha1.ConnectorConfig{
					{Name: "uri", Enabled: ptr.To(true), AllowAllOrigins: ptr.To(true)},
				},
			}
			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			cr.Spec.CustomConnectors = []dchv1alpha1.CustomConnector{entry}
			Expect(k8sClient.Update(ctx, cr)).To(Succeed())

			reconcileUntilReady(newReconciler(nil))

			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-config", Namespace: testNamespace}, cm)).To(Succeed())
			var cfg map[string]any
			Expect(toml.Unmarshal([]byte(cm.Data["config.toml"]), &cfg)).To(Succeed())
			connectors := cfg["connectors"].(map[string]any)
			uri := connectors["uri"].(map[string]any)
			Expect(uri["enabled"]).To(BeTrue())
			Expect(uri["allow_all_origins"]).To(BeTrue())
			Expect(uri).NotTo(HaveKey("allowed_origins"))
		})

		It("should apply the audit env to the custom connector deployment", func() {
			auditEnvOn := func(envName string) (string, bool) {
				deploy := &appsv1.Deployment{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, deploy)).To(Succeed())
				Expect(deploy.Spec.Template.Spec.Containers).NotTo(BeEmpty())
				Expect(deploy.Spec.Template.Spec.Containers[0].Name).To(Equal(nameFlightServiceContainer))
				for _, env := range deploy.Spec.Template.Spec.Containers[0].Env {
					if env.Name == envName {
						return env.Value, true
					}
				}
				return "", false
			}

			reconcileUntilReady(newReconciler(nil))

			value, found := auditEnvOn(envAuditEnabled)
			Expect(found).To(BeTrue(), "expected default-on %s on the custom connector deployment", envAuditEnabled)
			Expect(value).To(Equal("true"))
			value, found = auditEnvOn(envAuditLogQueries)
			Expect(found).To(BeTrue(), "expected default-off %s on the custom connector deployment", envAuditLogQueries)
			Expect(value).To(Equal("false"))

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			base := cr.DeepCopy()
			cr.Spec.Audit = &dchv1alpha1.Audit{Enabled: ptr.To(false), LogQueries: ptr.To(true)}
			Expect(k8sClient.Patch(ctx, cr, client.MergeFrom(base))).To(Succeed())

			reconcileUntilReady(newReconciler(nil))

			for _, envName := range []string{envAuditEnabled, envAuditLogQueries} {
				value, found := auditEnvOn(envName)
				Expect(found).To(BeTrue(), "expected explicit %s on the custom connector deployment", envName)
				Expect(value).To(Equal("false"), "unexpected %s on the custom connector deployment", envName)
			}
		})

		It("should apply replicas overrides to the custom connector deployment", func() {
			replicas := int32(2)
			entry := customEntry()
			entry.ServiceConfig = &dchv1alpha1.CustomConnectorServiceConfig{Replicas: &replicas}
			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			cr.Spec.CustomConnectors = []dchv1alpha1.CustomConnector{entry}
			Expect(k8sClient.Update(ctx, cr)).To(Succeed())

			reconcileUntilReady(newReconciler(nil))

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, deploy)).To(Succeed())
			Expect(*deploy.Spec.Replicas).To(Equal(int32(2)))
		})

		It("should create an InitDataConnectionType from the connectionType", func() {
			reconcileUntilReady(newReconciler(nil))

			idct := &dchv1alpha1.InitDataConnectionType{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: instanceName, Namespace: testNamespace}, idct)).To(Succeed())
			Expect(idct.Spec.Name).To(Equal(entryName))
			Expect(idct.Spec.Provider).To(Equal(entryName))
			Expect(*idct.Spec.Label).To(Equal("My Connector"))
			Expect(*idct.Spec.Description).To(Equal("A custom connector"))
			Expect(idct.Spec.CredentialsFields).To(HaveLen(1))
			Expect(idct.Spec.CredentialsFields[0].Name).To(Equal("HOST"))
			Expect(idct.Spec.CredentialsFields[0].Required).To(BeTrue())
			Expect(idct.Spec.Tags).To(Equal([]string{testCustomConnectorTag}))
			Expect(idct.Labels).To(HaveKeyWithValue(labelCustomConnector, entryName))
		})

		It("should honor explicit connectionType name and provider", func() {
			entry := customEntry()
			entry.ConnectionType.Name = "foodb"
			entry.ConnectionType.Provider = testCustomConnectorProvider
			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			cr.Spec.CustomConnectors = []dchv1alpha1.CustomConnector{entry}
			Expect(k8sClient.Update(ctx, cr)).To(Succeed())

			reconcileUntilReady(newReconciler(nil))

			idct := &dchv1alpha1.InitDataConnectionType{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: instanceName, Namespace: testNamespace}, idct)).To(Succeed())
			Expect(idct.Spec.Name).To(Equal("foodb"))
			Expect(idct.Spec.Provider).To(Equal(testCustomConnectorProvider))
		})

		It("should register the custom connector flight service with the REST service", func() {
			mock := &mockFlightServiceClient{}
			reconcileUntilReady(newReconciler(mock))

			fs := mock.registered(instanceName)
			Expect(fs).NotTo(BeNil(), "expected a registration for %s", instanceName)
			Expect(fs.Namespace).To(Equal(testNamespace))
			Expect(fs.InternalURL).To(Equal("https://" + np + instanceName + "." + testNamespace + ".svc:8443"))
			Expect(fs.ExternalURL).To(Equal(fs.InternalURL))
			Expect(fs.Status.Ready).To(BeTrue())

			Expect(mock.registered(crName+"-flight")).NotTo(BeNil(), "expected the default flight service to be registered too")
		})

		It("should report a connector registration conflict as degraded", func() {
			mock := &mockFlightServiceClient{
				registerFn: func(_ context.Context, _ string, fs FlightServiceRegistration) error {
					if fs.Name == instanceName {
						return ErrConnectorConflict
					}
					return nil
				},
			}

			req := reconcile.Request{NamespacedName: crKey}
			for range 10 {
				_, err := newReconciler(mock).Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
				simulateDeploymentReady(np + nameRestService)
				simulateDeploymentReady(np + crName + "-flight")
				simulateDeploymentReady(np + instanceName)
			}

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.Phase).To(Equal(conditionTypeReady))
			ready := meta.FindStatusCondition(cr.Status.Conditions, conditionTypeReady)
			Expect(ready).NotTo(BeNil())
			Expect(ready.Status).To(Equal(metav1.ConditionTrue))
			degraded := meta.FindStatusCondition(cr.Status.Conditions, conditionTypeDegraded)
			Expect(degraded).NotTo(BeNil())
			Expect(degraded.Status).To(Equal(metav1.ConditionTrue))
			Expect(degraded.Reason).To(Equal("FlightRegistrationError"))
			Expect(degraded.Message).To(ContainSubstring(instanceName))
			Expect(mock.registered(crName + "-flight")).NotTo(BeNil())
			Expect(mock.registered(instanceName)).To(BeNil())
		})

		It("should register built-in services and stay degraded while the custom connector deployment is not ready", func() {
			mock := &mockFlightServiceClient{}
			r := newReconciler(mock)
			req := reconcile.Request{NamespacedName: crKey}

			_, err := r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			simulateDeploymentReady(np + nameRestService)
			simulateDeploymentReady(np + crName + "-flight")

			_, err = r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			// Built-in readiness and registration are not blocked by the
			// not-yet-ready custom connector deployment.
			Expect(cr.Status.Phase).To(Equal(conditionTypeReady))
			ready := meta.FindStatusCondition(cr.Status.Conditions, conditionTypeReady)
			Expect(ready).NotTo(BeNil())
			Expect(ready.Status).To(Equal(metav1.ConditionTrue))
			Expect(mock.registered(crName+"-flight")).NotTo(BeNil(), "expected the default flight service to be registered")
			Expect(mock.registered(instanceName)).To(BeNil(), "expected the custom connector to be skipped")

			degraded := meta.FindStatusCondition(cr.Status.Conditions, conditionTypeDegraded)
			Expect(degraded).NotTo(BeNil())
			Expect(degraded.Status).To(Equal(metav1.ConditionTrue))
			Expect(degraded.Reason).To(Equal("CustomConnectorUnavailable"))
			Expect(degraded.Message).To(ContainSubstring(np + instanceName))

			simulateDeploymentReady(np + instanceName)
			_, err = r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(mock.registered(instanceName)).NotTo(BeNil())
			degraded = meta.FindStatusCondition(cr.Status.Conditions, conditionTypeDegraded)
			Expect(degraded).NotTo(BeNil())
			Expect(degraded.Status).To(Equal(metav1.ConditionFalse))
		})

		It("should delete the custom connector resources when the entry is removed", func() {
			mock := &mockFlightServiceClient{}
			reconcileUntilReady(newReconciler(mock))

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			cr.Spec.CustomConnectors = nil
			Expect(k8sClient.Update(ctx, cr)).To(Succeed())

			reconcileUntilReady(newReconciler(mock))
			Expect(mock.deletions).To(ContainElement(instanceName))

			err := k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, &appsv1.Deployment{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, &corev1.Service{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-config", Namespace: testNamespace}, &corev1.ConfigMap{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-sa", Namespace: testNamespace}, &corev1.ServiceAccount{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, &networkingv1.NetworkPolicy{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName + "-auth-delegator"}, &rbacv1.ClusterRoleBinding{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: instanceName, Namespace: testNamespace}, &dchv1alpha1.InitDataConnectionType{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())

			// The default flight service must be untouched.
			err = k8sClient.Get(ctx, types.NamespacedName{Name: np + crName + "-flight", Namespace: testNamespace}, &appsv1.Deployment{})
			Expect(err).NotTo(HaveOccurred())
		})

		It("should stay Ready but degraded when the REST service is unavailable for custom connector registration", func() {
			mock := &mockFlightServiceClient{
				registerFn: func(_ context.Context, _ string, fs FlightServiceRegistration) error {
					if fs.Name == instanceName {
						return ErrServiceUnavailable
					}
					return nil
				},
			}

			req := reconcile.Request{NamespacedName: crKey}
			for range 10 {
				_, err := newReconciler(mock).Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
				simulateDeploymentReady(np + nameRestService)
				simulateDeploymentReady(np + crName + "-flight")
				simulateDeploymentReady(np + instanceName)
			}

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.Phase).To(Equal(conditionTypeReady))

			ready := meta.FindStatusCondition(cr.Status.Conditions, conditionTypeReady)
			Expect(ready).NotTo(BeNil())
			Expect(ready.Status).To(Equal(metav1.ConditionTrue))

			var degraded *metav1.Condition
			for i := range cr.Status.Conditions {
				if cr.Status.Conditions[i].Type == conditionTypeDegraded {
					degraded = &cr.Status.Conditions[i]
					break
				}
			}
			Expect(degraded).NotTo(BeNil())
			Expect(degraded.Status).To(Equal(metav1.ConditionTrue))
			Expect(degraded.Reason).To(Equal("FlightRegistrationError"))
		})

		It("should register later entries when an earlier entry's registration fails", func() {
			second := customEntry()
			second.Name = entryName2
			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			cr.Spec.CustomConnectors = []dchv1alpha1.CustomConnector{customEntry(), second}
			Expect(k8sClient.Update(ctx, cr)).To(Succeed())

			mock := &mockFlightServiceClient{
				registerFn: func(_ context.Context, _ string, fs FlightServiceRegistration) error {
					if fs.Name == instanceName {
						return ErrServiceUnavailable
					}
					return nil
				},
			}

			req := reconcile.Request{NamespacedName: crKey}
			for range 10 {
				_, err := newReconciler(mock).Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())

				updated := &dchv1alpha1.DataConnectService{}
				Expect(k8sClient.Get(ctx, crKey, updated)).To(Succeed())
				if updated.Status.Phase == conditionTypeReady {
					break
				}
				for _, name := range []string{
					np + nameRestService,
					np + crName + "-flight",
					np + instanceName,
					np + instanceName2,
				} {
					if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, &appsv1.Deployment{}); err == nil {
						simulateDeploymentReady(name)
					}
				}
			}

			// The failing entry degrades without blocking the built-in
			// flight service or the later healthy entry.
			Expect(mock.registered(crName+"-flight")).NotTo(BeNil(), "expected the default flight service to be registered")
			Expect(mock.registered(instanceName)).To(BeNil(), "expected the failing entry to remain unregistered")
			Expect(mock.registered(instanceName2)).NotTo(BeNil(), "expected the later healthy entry to be registered")

			updated := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, updated)).To(Succeed())
			Expect(updated.Status.Phase).To(Equal(conditionTypeReady))
			degraded := meta.FindStatusCondition(updated.Status.Conditions, conditionTypeDegraded)
			Expect(degraded).NotTo(BeNil())
			Expect(degraded.Status).To(Equal(metav1.ConditionTrue))
			Expect(degraded.Reason).To(Equal("FlightRegistrationError"))
			Expect(degraded.Message).To(ContainSubstring(instanceName))
		})

		It("should clean up a failed entry and still reconcile and register later entries", func() {
			second := customEntry()
			second.Name = entryName2
			removedName := "removed-connector"
			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			cr.Spec.CustomConnectors = []dchv1alpha1.CustomConnector{customEntry(), second}
			Expect(k8sClient.Update(ctx, cr)).To(Succeed())

			removedDeploymentName := np + customConnectorResourceName(crName, removedName)
			removedDeployment := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      removedDeploymentName,
					Namespace: testNamespace,
					Labels:    map[string]string{labelCustomConnector: removedName},
				},
				Spec: appsv1.DeploymentSpec{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{testAppLabel: removedName}},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{testAppLabel: removedName}},
						Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: nameFlightServiceContainer, Image: entryImage}}},
					},
				},
			}
			Expect(k8sClient.Create(ctx, removedDeployment)).To(Succeed())

			mock := &mockFlightServiceClient{}
			r := newReconciler(mock)
			r.Client = &rejectCustomConnectorDeploymentPatchClient{
				Client:         k8sClient,
				deploymentName: np + instanceName,
			}
			req := reconcile.Request{NamespacedName: crKey}
			for range 10 {
				_, err := r.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
				for _, name := range []string{np + nameRestService, np + crName + "-flight", np + instanceName2} {
					if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, &appsv1.Deployment{}); err == nil {
						simulateDeploymentReady(name)
					}
				}
				updated := &dchv1alpha1.DataConnectService{}
				Expect(k8sClient.Get(ctx, crKey, updated)).To(Succeed())
				if updated.Status.Phase == conditionTypeReady && mock.registered(instanceName2) != nil {
					break
				}
			}

			Expect(mock.registered(crName + "-flight")).NotTo(BeNil())
			Expect(mock.registered(instanceName)).To(BeNil())
			Expect(mock.registered(instanceName2)).NotTo(BeNil())
			Expect(mock.deletions).To(ContainElement(instanceName))
			Expect(mock.deletions).To(ContainElement(customConnectorResourceName(crName, removedName)))

			for _, name := range []string{
				np + instanceName,
				np + instanceName + "-config",
				np + instanceName + "-sa",
			} {
				var obj client.Object
				switch {
				case strings.HasSuffix(name, "-config"):
					obj = &corev1.ConfigMap{}
				case strings.HasSuffix(name, "-sa"):
					obj = &corev1.ServiceAccount{}
				default:
					obj = &appsv1.Deployment{}
				}
				Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, obj))).To(BeTrue(), "expected failed entry resource %s to be cleaned up", name)
			}
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, &corev1.Service{}))).To(BeTrue())
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, &networkingv1.NetworkPolicy{}))).To(BeTrue())
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: removedDeploymentName, Namespace: testNamespace}, &appsv1.Deployment{}))).To(BeTrue())
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: instanceName, Namespace: testNamespace}, &dchv1alpha1.InitDataConnectionType{}))).To(BeTrue())
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: instanceName2, Namespace: testNamespace}, &dchv1alpha1.InitDataConnectionType{})).To(Succeed())

			updated := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, updated)).To(Succeed())
			degraded := meta.FindStatusCondition(updated.Status.Conditions, conditionTypeDegraded)
			Expect(degraded).NotTo(BeNil())
			Expect(degraded.Reason).To(Equal("CustomConnectorError"))
			Expect(degraded.Message).To(ContainSubstring(entryName))
		})

		It("should not create an InitDataConnectionType when connectionType is omitted", func() {
			entry := customEntry()
			entry.ConnectionType = nil
			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			cr.Spec.CustomConnectors = []dchv1alpha1.CustomConnector{entry}
			Expect(k8sClient.Update(ctx, cr)).To(Succeed())

			reconcileUntilReady(newReconciler(nil))

			err := k8sClient.Get(ctx, types.NamespacedName{Name: instanceName, Namespace: testNamespace}, &dchv1alpha1.InitDataConnectionType{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + instanceName, Namespace: testNamespace}, deploy)).To(Succeed())
		})
	})

	Context("When a custom connector name overflows the derived Service name", func() {
		longEntryName := strings.Repeat("e", 33) // dch- (4) + crName (26) + "-" (1) + 33 = 64 > 63.

		BeforeEach(func() {
			longEntry := customEntry()
			longEntry.Name = longEntryName
			createCR(longEntry)
		})

		AfterEach(func() {
			cleanupCustomConnectorResources()
			deleteCR()
		})

		It("should reject the spec without blocking built-in registration", func() {
			mock := &mockFlightServiceClient{}
			r := newReconciler(mock)
			for range 10 {
				_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
				Expect(err).NotTo(HaveOccurred())

				updated := &dchv1alpha1.DataConnectService{}
				Expect(k8sClient.Get(ctx, crKey, updated)).To(Succeed())
				if updated.Status.Phase == conditionTypeReady {
					break
				}
				for _, name := range []string{np + nameRestService, np + crName + "-flight"} {
					if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, &appsv1.Deployment{}); err == nil {
						simulateDeploymentReady(name)
					}
				}
			}

			updated := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, updated)).To(Succeed())
			Expect(updated.Status.Phase).To(Equal(conditionTypeReady))

			// The rejected spec degrades only the custom connector path.
			degraded := meta.FindStatusCondition(updated.Status.Conditions, conditionTypeDegraded)
			Expect(degraded).NotTo(BeNil(), "expected a degraded condition for the oversized connector name")
			Expect(degraded.Status).To(Equal(metav1.ConditionTrue))
			Expect(degraded.Reason).To(Equal("CustomConnectorError"))
			Expect(degraded.Message).To(ContainSubstring("shorten either name"))

			// Built-in flight service registration is not blocked by the
			// rejected custom connector spec.
			Expect(mock.registered(crName+"-flight")).NotTo(BeNil(), "expected the default flight service to be registered")

			err := k8sClient.Get(ctx, types.NamespacedName{
				Name:      np + crName + "-" + longEntryName,
				Namespace: testNamespace,
			}, &appsv1.Deployment{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected no deployment for the rejected entry")
		})
	})

	Context("When a custom connector is named flight", func() {
		BeforeEach(func() {
			entry := customEntry()
			entry.Name = "flight"
			createCR(entry)
		})

		AfterEach(func() {
			cleanupCustomConnectorResources()
			deleteCR()
		})

		It("should reject the spec before overwriting the default Flight service", func() {
			r := newReconciler(nil)
			var degraded *metav1.Condition
			for range 10 {
				_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
				Expect(err).NotTo(HaveOccurred())

				updated := &dchv1alpha1.DataConnectService{}
				Expect(k8sClient.Get(ctx, crKey, updated)).To(Succeed())
				if meta.IsStatusConditionTrue(updated.Status.Conditions, conditionTypeDegraded) {
					degraded = meta.FindStatusCondition(updated.Status.Conditions, conditionTypeDegraded)
					break
				}
				for _, name := range []string{np + nameRestService, np + crName + "-flight"} {
					if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, &appsv1.Deployment{}); err == nil {
						simulateDeploymentReady(name)
					}
				}
			}
			Expect(degraded).NotTo(BeNil(), "expected a degraded condition for the reserved connector name")
			Expect(degraded.Reason).To(Equal("CustomConnectorError"))
			Expect(degraded.Message).To(ContainSubstring("collides with the default Flight service"))

			By("verifying the default flight deployment was not overwritten")
			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + crName + "-flight", Namespace: testNamespace}, deploy)).To(Succeed())
			var image string
			for _, container := range deploy.Spec.Template.Spec.Containers {
				if container.Name == nameFlightServiceContainer {
					image = container.Image
				}
			}
			Expect(image).To(Equal("quay.io/opendatahub/odh-data-connect-hub-flight:odh-stable"))
		})
	})

	Context("When two custom connectors share an effective routing key", func() {
		BeforeEach(func() {
			second := customEntry()
			second.Name = "my-connector-2"
			second.ConnectionType = &dchv1alpha1.CustomConnectionType{
				Provider: testCustomConnectorEntryName,
			}
			createCR(customEntry(), second)
		})

		AfterEach(func() {
			cleanupCustomConnectorResources()
			deleteCR()
		})

		It("should reject the spec before any custom connector resources are created", func() {
			r := newReconciler(nil)
			var degraded *metav1.Condition
			for range 10 {
				_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
				Expect(err).NotTo(HaveOccurred())

				updated := &dchv1alpha1.DataConnectService{}
				Expect(k8sClient.Get(ctx, crKey, updated)).To(Succeed())
				if meta.IsStatusConditionTrue(updated.Status.Conditions, conditionTypeDegraded) {
					degraded = meta.FindStatusCondition(updated.Status.Conditions, conditionTypeDegraded)
					break
				}
				for _, name := range []string{np + nameRestService, np + crName + "-flight"} {
					if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, &appsv1.Deployment{}); err == nil {
						simulateDeploymentReady(name)
					}
				}
			}
			Expect(degraded).NotTo(BeNil(), "expected a degraded condition for the duplicate routing key")
			Expect(degraded.Reason).To(Equal("CustomConnectorError"))
			Expect(degraded.Message).To(ContainSubstring("share the effective provider"))

			for _, name := range []string{np + instanceName, np + crName + "-my-connector-2"} {
				err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, &appsv1.Deployment{})
				Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected no deployment for %s", name)
			}
		})
	})
})

var _ = Describe("buildCustomConnectorIDCTSpec", func() {
	It("defaults name and provider to the entry name", func() {
		entry := &dchv1alpha1.CustomConnector{
			Name:           testCustomConnectorEntryName,
			Image:          testCustomConnectorEntryImg,
			ConnectionType: &dchv1alpha1.CustomConnectionType{},
		}
		spec := buildCustomConnectorIDCTSpec(entry)
		Expect(spec.Name).To(Equal("my-connector"))
		Expect(spec.Provider).To(Equal("my-connector"))
		Expect(spec.CredentialsFields).NotTo(BeNil())
		Expect(spec.CredentialsFields).To(BeEmpty())
	})

	It("keeps explicit name and provider", func() {
		entry := &dchv1alpha1.CustomConnector{
			Name:  testCustomConnectorEntryName,
			Image: testCustomConnectorEntryImg,
			ConnectionType: &dchv1alpha1.CustomConnectionType{
				Name:     "foodb",
				Provider: testCustomConnectorProvider,
			},
		}
		spec := buildCustomConnectorIDCTSpec(entry)
		Expect(spec.Name).To(Equal("foodb"))
		Expect(spec.Provider).To(Equal(testCustomConnectorProvider))
	})

	It("maps credentials fields and tags unchanged", func() {
		entry := &dchv1alpha1.CustomConnector{
			Name:  testCustomConnectorEntryName,
			Image: testCustomConnectorEntryImg,
			ConnectionType: &dchv1alpha1.CustomConnectionType{
				CredentialsFields: []dchv1alpha1.CredentialsField{
					{Name: "HOST", Label: "Host", Required: true, Type: testFieldType},
				},
				Tags: []string{"alpha", "beta"},
			},
		}
		spec := buildCustomConnectorIDCTSpec(entry)
		Expect(spec.CredentialsFields).To(Equal(entry.ConnectionType.CredentialsFields))
		Expect(spec.Tags).To(Equal([]string{"alpha", "beta"}))
	})

	It("maps enum credentials fields unchanged", func() {
		entry := &dchv1alpha1.CustomConnector{
			Name:  testCustomConnectorEntryName,
			Image: testCustomConnectorEntryImg,
			ConnectionType: &dchv1alpha1.CustomConnectionType{
				CredentialsFields: []dchv1alpha1.CredentialsField{
					{
						Name:         "AUTH_METHOD",
						Label:        "Authentication method",
						Required:     true,
						Type:         fieldTypeEnum,
						Description:  ptr.To("How to authenticate against the source"),
						DefaultValue: ptr.To("apikey"),
						Sensitive:    true,
						Multiple:     true,
						EnumValues: []dchv1alpha1.EnumValue{
							{Value: "apikey", Label: "API key"},
							{Value: "basic", Label: "Basic auth"},
						},
					},
					{
						Name:         testFieldName,
						Label:        testFieldLabel,
						Required:     true,
						Type:         testFieldType,
						Description:  ptr.To("Endpoint hostname"),
						DefaultValue: ptr.To("localhost:8080"),
					},
				},
			},
		}
		spec := buildCustomConnectorIDCTSpec(entry)
		Expect(spec.CredentialsFields).To(Equal(entry.ConnectionType.CredentialsFields))

		authMethod := spec.CredentialsFields[0]
		Expect(authMethod.Type).To(Equal(fieldTypeEnum))
		Expect(authMethod.Multiple).To(BeTrue())
		Expect(authMethod.Sensitive).To(BeTrue())
		Expect(authMethod.DefaultValue).To(Equal(ptr.To("apikey")))
		Expect(authMethod.Description).To(Equal(ptr.To("How to authenticate against the source")))
		Expect(authMethod.EnumValues).To(Equal([]dchv1alpha1.EnumValue{
			{Value: "apikey", Label: "API key"},
			{Value: "basic", Label: "Basic auth"},
		}))

		host := spec.CredentialsFields[1]
		Expect(host.Type).To(Equal(testFieldType))
		Expect(host.Sensitive).To(BeFalse())
		Expect(host.Multiple).To(BeFalse())
		Expect(host.DefaultValue).To(Equal(ptr.To("localhost:8080")))
		Expect(host.Description).To(Equal(ptr.To("Endpoint hostname")))
		Expect(host.EnumValues).To(BeEmpty())
	})
})

var _ = Describe("customConnectorRoutingKey", func() {
	It("uses the configured provider", func() {
		entry := &dchv1alpha1.CustomConnector{
			Name: testCustomConnectorEntryName,
			ConnectionType: &dchv1alpha1.CustomConnectionType{
				Provider: testCustomConnectorProvider,
			},
		}

		Expect(customConnectorRoutingKey(entry)).To(Equal(testCustomConnectorProvider))
	})

	It("falls back to the connector entry name", func() {
		entry := &dchv1alpha1.CustomConnector{Name: testCustomConnectorEntryName}

		Expect(customConnectorRoutingKey(entry)).To(Equal(testCustomConnectorEntryName))
	})
})

var _ = Describe("validateCustomConnectorRoutingKeys", func() {
	crWith := func(entries ...dchv1alpha1.CustomConnector) *dchv1alpha1.DataConnectService {
		return &dchv1alpha1.DataConnectService{
			Spec: dchv1alpha1.DataConnectServiceSpec{CustomConnectors: entries},
		}
	}

	It("accepts entries with distinct routing keys", func() {
		explicit := dchv1alpha1.CustomConnector{
			Name:           testCustomConnectorEntryName,
			ConnectionType: &dchv1alpha1.CustomConnectionType{Provider: testCustomConnectorProvider},
		}
		defaulted := dchv1alpha1.CustomConnector{Name: "other-connector"}

		Expect(validateCustomConnectorRoutingKeys(crWith(explicit, defaulted))).To(Succeed())
	})

	It("rejects two entries with the same explicit provider", func() {
		first := dchv1alpha1.CustomConnector{
			Name:           testCustomConnectorEntryName,
			ConnectionType: &dchv1alpha1.CustomConnectionType{Provider: testCustomConnectorProvider},
		}
		second := dchv1alpha1.CustomConnector{
			Name:           testCustomConnectorEntryName + "-2",
			ConnectionType: &dchv1alpha1.CustomConnectionType{Provider: testCustomConnectorProvider},
		}

		err := validateCustomConnectorRoutingKeys(crWith(first, second))
		Expect(err).To(MatchError(ContainSubstring(testCustomConnectorEntryName + "-2")))
		Expect(err).To(MatchError(ContainSubstring(testCustomConnectorProvider)))
		Expect(err).To(MatchError(ContainSubstring("share the effective provider")))
	})

	It("rejects a provider colliding with another entry's defaulted key", func() {
		defaulted := dchv1alpha1.CustomConnector{Name: testCustomConnectorEntryName}
		explicit := dchv1alpha1.CustomConnector{
			Name:           testCustomConnectorEntryName + "-2",
			ConnectionType: &dchv1alpha1.CustomConnectionType{Provider: testCustomConnectorEntryName},
		}

		err := validateCustomConnectorRoutingKeys(crWith(defaulted, explicit))
		Expect(err).To(MatchError(ContainSubstring("share the effective provider")))
	})
})

var _ = Describe("validateCustomConnectorNameLengths", func() {
	entry := func(name string) dchv1alpha1.CustomConnector {
		return dchv1alpha1.CustomConnector{Name: name}
	}
	crNamed := func(crName string, entries ...dchv1alpha1.CustomConnector) *dchv1alpha1.DataConnectService {
		return &dchv1alpha1.DataConnectService{
			ObjectMeta: metav1.ObjectMeta{Name: crName},
			Spec:       dchv1alpha1.DataConnectServiceSpec{CustomConnectors: entries},
		}
	}

	It("accepts a combination that exactly fills the derived Service name", func() {
		// dch- (4) + crName (26) + "-" (1) + entry (32) = 63.
		Expect(validateCustomConnectorNameLengths(
			crNamed(strings.Repeat("d", 26), entry(strings.Repeat("e", 32))),
		)).To(Succeed())
	})

	It("rejects a combination that overflows the derived Service name", func() {
		err := validateCustomConnectorNameLengths(
			crNamed(strings.Repeat("d", 26), entry(strings.Repeat("e", 33))),
		)
		Expect(err).To(MatchError(ContainSubstring("customConnectors entry")))
		Expect(err).To(MatchError(ContainSubstring("shorten either name")))
	})
})

var _ = Describe("validateCustomConnectorReservedNames", func() {
	crWith := func(crName string, entries ...dchv1alpha1.CustomConnector) *dchv1alpha1.DataConnectService {
		return &dchv1alpha1.DataConnectService{
			ObjectMeta: metav1.ObjectMeta{Name: crName},
			Spec:       dchv1alpha1.DataConnectServiceSpec{CustomConnectors: entries},
		}
	}

	It("rejects the entry whose derived name matches the default Flight service", func() {
		err := validateCustomConnectorReservedNames(
			crWith("default-dataconnectservice", dchv1alpha1.CustomConnector{Name: "flight"}),
		)
		Expect(err).To(MatchError(ContainSubstring("collides with the default Flight service")))
		Expect(err).To(MatchError(ContainSubstring("default-dataconnectservice-flight")))
	})

	It("accepts names that only resemble the default service", func() {
		cr := crWith("default-dataconnectservice",
			dchv1alpha1.CustomConnector{Name: "fligh"},
			dchv1alpha1.CustomConnector{Name: "flight-sa"},
			dchv1alpha1.CustomConnector{Name: "my-flight"},
		)
		Expect(validateCustomConnectorReservedNames(cr)).To(Succeed())
	})
})

var _ = Describe("customConnectorResourceName", func() {
	It("embeds the entry name after the CR name", func() {
		Expect(customConnectorResourceName("default-dataconnectservice", "foodb")).
			To(Equal("default-dataconnectservice-foodb"))
	})
})

var _ = Describe("buildCustomConnectorHTTPRoute", func() {
	const (
		crName      = "default-dataconnectservice"
		entryName   = testCustomConnectorEntryName
		serviceName = "dch-default-dataconnectservice-my-connector"
		routingKey  = "my-connector"
	)

	gateway := dchv1alpha1.Gateway{Name: "dch-gateway", Namespace: "dch-gateway-ns"}

	It("builds a header-routed HTTPRoute to the entry flight service", func() {
		obj := buildCustomConnectorHTTPRoute(crName, entryName, serviceName, routingKey, gateway)

		Expect(obj.GetAPIVersion()).To(Equal("gateway.networking.k8s.io/v1"))
		Expect(obj.GetKind()).To(Equal(kindHTTPRoute))
		Expect(obj.GetName()).To(Equal(customConnectorRouteName(crName, entryName)))
		Expect(obj.GetLabels()).To(HaveKeyWithValue("app.kubernetes.io/part-of", "data-connect-hub"))

		route := &gatewayv1.HTTPRoute{}
		Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, route)).To(Succeed())

		Expect(route.Spec.ParentRefs).To(HaveLen(1))
		Expect(route.Spec.ParentRefs[0].Group).To(Equal(ptr.To(gatewayv1.Group("gateway.networking.k8s.io"))))
		Expect(route.Spec.ParentRefs[0].Kind).To(Equal(ptr.To(gatewayv1.Kind("Gateway"))))
		Expect(string(route.Spec.ParentRefs[0].Name)).To(Equal(gateway.Name))
		Expect(route.Spec.ParentRefs[0].Namespace).To(Equal(ptr.To(gatewayv1.Namespace(gateway.Namespace))))

		Expect(route.Spec.Hostnames).To(BeEmpty())

		Expect(route.Spec.Rules).To(HaveLen(1))
		rule := route.Spec.Rules[0]
		Expect(rule.Matches).To(HaveLen(2))
		for i, path := range []string{flightGRPCHealthPath, flightGRPCServicePath} {
			Expect(rule.Matches[i].Path).NotTo(BeNil())
			Expect(*rule.Matches[i].Path.Value).To(Equal(path))
			Expect(rule.Matches[i].Headers).To(ConsistOf(gatewayv1.HTTPHeaderMatch{
				Name:  gatewayv1.HTTPHeaderName(connectorRouteHeader),
				Value: routingKey,
			}))
		}

		Expect(rule.BackendRefs).To(HaveLen(1))
		Expect(string(rule.BackendRefs[0].Name)).To(Equal(serviceName))
		Expect(int(*rule.BackendRefs[0].Port)).To(Equal(flightServicePort))
	})

	It("keeps hostile values from altering the route structure", func() {
		hostileKey := "x}, {name: injected, value: pwned"
		hostileGateway := dchv1alpha1.Gateway{Name: "gw # comment\nrules: []", Namespace: "ns: ns"}
		obj := buildCustomConnectorHTTPRoute(crName, entryName, serviceName, hostileKey, hostileGateway)

		route := &gatewayv1.HTTPRoute{}
		Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, route)).To(Succeed())

		Expect(string(route.Spec.ParentRefs[0].Name)).To(Equal(hostileGateway.Name))
		Expect(string(*route.Spec.ParentRefs[0].Namespace)).To(Equal(hostileGateway.Namespace))

		Expect(route.Spec.Rules).To(HaveLen(1))
		rule := route.Spec.Rules[0]
		Expect(rule.Matches).To(HaveLen(2))
		for i := range rule.Matches {
			Expect(rule.Matches[i].Headers).To(HaveLen(1))
			Expect(rule.Matches[i].Headers[0].Name).To(Equal(gatewayv1.HTTPHeaderName(connectorRouteHeader)))
			Expect(rule.Matches[i].Headers[0].Value).To(Equal(hostileKey))
		}
		Expect(rule.BackendRefs).To(HaveLen(1))
		Expect(string(rule.BackendRefs[0].Name)).To(Equal(serviceName))
	})
})
