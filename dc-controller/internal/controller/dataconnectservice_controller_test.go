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
	"path/filepath"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	toml "github.com/pelletier/go-toml/v2"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

type denyInitDataConnectionTypeDeletes struct {
	client.Client
}

func (c denyInitDataConnectionTypeDeletes) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*dchv1alpha1.InitDataConnectionType); ok {
		return fmt.Errorf("injected InitDataConnectionType delete failure")
	}
	return c.Client.Delete(ctx, obj, opts...)
}

var _ = Describe("DataConnectService Controller", func() {
	const (
		resourceName    = "default-dataconnectservice"
		targetNamespace = "default"
		testRestImage   = "quay.io/opendatahub/odh-data-connect-hub-rest:odh-stable"
		testFlightImage = "quay.io/opendatahub/odh-data-connect-hub-flight:odh-stable"

		// Kustomize adds this prefix to all resource names.
		np                  = "dch-"
		flightResourceName  = np + resourceName + "-flight"
		controllerNamespace = "controller-ns"
		rhoaiGatewayNS      = "openshift-ingress"
	)

	ctx := context.Background()

	crKey := types.NamespacedName{Name: resourceName, Namespace: targetNamespace}

	manifestsPath := filepath.Join("..", "..", "..", "config")

	// globalNamespaceConfig is the feature configuration reconciler() uses;
	// specs that enable it reset it afterwards.
	var globalNamespaceConfig GlobalNamespaceConfig

	reconciler := func() *DataConnectServiceReconciler {
		return &DataConnectServiceReconciler{
			Client:                   k8sClient,
			Scheme:                   k8sClient.Scheme(),
			ManifestsPath:            manifestsPath,
			RestImage:                testRestImage,
			FlightImage:              testFlightImage,
			KubeRbacProxyImage:       "quay.io/opendatahub/odh-kube-rbac-proxy:odh-stable",
			ControllerNamespace:      controllerNamespace,
			ControllerServiceAccount: "test-controller",
			GlobalNamespaceConfig:    globalNamespaceConfig,
			APIReader:                k8sClient,
		}
	}

	expectPolicyNamespace := func(name string, ingressIndex int, namespace string) {
		policy := &networkingv1.NetworkPolicy{}
		key := types.NamespacedName{Name: name, Namespace: targetNamespace}
		ExpectWithOffset(1, k8sClient.Get(ctx, key, policy)).To(Succeed())
		ExpectWithOffset(1, policy.Spec.Ingress[ingressIndex].From[0].NamespaceSelector.MatchLabels).
			To(HaveKeyWithValue("kubernetes.io/metadata.name", namespace))
	}

	expectGatewayPolicy := func(gatewayName, gatewayNamespace string) {
		for _, tc := range []struct {
			name         string
			ingressIndex int
		}{
			{np + nameRestService, 0},
			{flightResourceName, 1},
		} {
			policy := &networkingv1.NetworkPolicy{}
			key := types.NamespacedName{Name: tc.name, Namespace: targetNamespace}
			ExpectWithOffset(1, k8sClient.Get(ctx, key, policy)).To(Succeed())
			peer := policy.Spec.Ingress[tc.ingressIndex].From[0]
			ExpectWithOffset(1, peer.NamespaceSelector.MatchLabels).
				To(HaveKeyWithValue("kubernetes.io/metadata.name", gatewayNamespace))
			ExpectWithOffset(1, peer.PodSelector.MatchLabels).
				To(HaveKeyWithValue("gateway.networking.k8s.io/gateway-name", gatewayName))
		}
	}

	findContainer := func(deploy *appsv1.Deployment, name string) *corev1.Container {
		for i := range deploy.Spec.Template.Spec.Containers {
			if deploy.Spec.Template.Spec.Containers[i].Name == name {
				return &deploy.Spec.Template.Spec.Containers[i]
			}
		}
		return nil
	}

	cleanupOperatorResources := func() {
		_ = k8sClient.Delete(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: applicationClaimName}})
		var idcts dchv1alpha1.InitDataConnectionTypeList
		if err := k8sClient.List(ctx, &idcts, client.InNamespace(targetNamespace)); err == nil {
			for i := range idcts.Items {
				_ = k8sClient.Delete(ctx, &idcts.Items[i])
			}
		}
		for _, name := range []string{np + nameRestService, flightResourceName} {
			_ = k8sClient.Delete(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: targetNamespace}})
			_ = k8sClient.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: targetNamespace}})
			_ = k8sClient.Delete(ctx, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: targetNamespace}})
		}
		for _, name := range []string{
			np + "params",
			np + nameRestService + "-config",
			flightResourceName + "-config",
			np + nameRestService + "-kube-rbac-proxy-config",
		} {
			_ = k8sClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: targetNamespace}})
		}
		for _, name := range []string{np + nameDataConnectHub + "-sa", flightResourceName + "-sa"} {
			_ = k8sClient.Delete(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: targetNamespace}})
		}
		_ = k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: nameDatabaseConfig, Namespace: targetNamespace}})
		for _, name := range []string{np + "kube-rbac-proxy-auth-review", np + "read", np + "read-write", np + "admin"} {
			_ = k8sClient.Delete(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}})
		}
		for _, name := range []string{np + "kube-rbac-proxy-auth-review", np + "flight-auth-delegator"} {
			_ = k8sClient.Delete(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}})
		}
		_ = k8sClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: platformConfigName, Namespace: targetNamespace}})
		// envtest runs no garbage collector, so owned IDCTs outlive the CR.
		_ = k8sClient.DeleteAllOf(ctx, &dchv1alpha1.InitDataConnectionType{}, client.InNamespace(targetNamespace))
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

	simulateDeploymentReady := func(name string) {
		deploy := &appsv1.Deployment{}
		ExpectWithOffset(1, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: targetNamespace}, deploy)).To(Succeed())
		deploy.Status.Replicas = *deploy.Spec.Replicas
		deploy.Status.ReadyReplicas = *deploy.Spec.Replicas
		deploy.Status.AvailableReplicas = *deploy.Spec.Replicas
		deploy.Status.UpdatedReplicas = *deploy.Spec.Replicas
		deploy.Status.ObservedGeneration = deploy.Generation
		ExpectWithOffset(1, k8sClient.Status().Update(ctx, deploy)).To(Succeed())
	}

	reconcileUntilReady := func() {
		r := reconciler()
		req := reconcile.Request{NamespacedName: crKey}

		for range 10 {
			result, err := r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			if cr.Status.Phase == conditionTypeReady {
				return
			}

			for _, name := range []string{np + nameRestService, flightResourceName} {
				deploy := &appsv1.Deployment{}
				if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: targetNamespace}, deploy); err == nil {
					simulateDeploymentReady(name)
				}
			}

			if result.RequeueAfter == 0 {
				break
			}
		}

		cr := &dchv1alpha1.DataConnectService{}
		Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
		Expect(cr.Status.Phase).To(Equal(conditionTypeReady))
	}

	createDatabaseSecret := func() {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      nameDatabaseConfig,
				Namespace: targetNamespace,
			},
			StringData: map[string]string{
				"DATABASE_URL":       "postgresql://dch:testpass@postgres:5432/dataconnecthub",
				nameSecretConfigTOML: "[database]\nurl = \"postgresql://dch:testpass@postgres:5432/dataconnecthub\"\n",
			},
		}
		Expect(k8sClient.Create(ctx, secret)).To(Succeed())
	}

	Context("When reconciling with default spec", func() {
		BeforeEach(func() {
			createDatabaseSecret()
			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: targetNamespace,
				},
				Spec: dchv1alpha1.DataConnectServiceSpec{},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		AfterEach(func() {
			cleanupOperatorResources()
			deleteCR()
		})

		It("should create rest-service and flight-service deployments", func() {
			reconcileUntilReady()

			restDeploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, restDeploy)).To(Succeed())
			restContainer := findContainer(restDeploy, nameRestServiceContainer)
			Expect(restContainer).NotTo(BeNil())
			Expect(restContainer.Image).To(Equal(testRestImage))
			Expect(restContainer.ImagePullPolicy).To(Equal(corev1.PullAlways))
			Expect(*restDeploy.Spec.Replicas).To(Equal(int32(1)))

			flightDeploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: flightResourceName, Namespace: targetNamespace}, flightDeploy)).To(Succeed())
			Expect(findContainer(flightDeploy, nameFlightServiceContainer)).NotTo(BeNil())
			Expect(flightDeploy.Spec.Template.Spec.Containers[0].Image).To(Equal(testFlightImage))

			restConfig := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService + "-config", Namespace: targetNamespace}, restConfig)).To(Succeed())
			var restConfigTOML map[string]any
			Expect(toml.Unmarshal([]byte(restConfig.Data["config.toml"]), &restConfigTOML)).To(Succeed())
			flightService, ok := restConfigTOML["flight-service"].(map[string]any)
			Expect(ok).To(BeTrue(), "expected [flight-service] section in REST config")
			Expect(flightService["address"]).To(Equal(flightResourceName + "." + targetNamespace + ".svc"))
		})

		It("sets AUDIT_ENABLED=false on both deployments when audit is explicitly disabled", func() {
			auditEnvOn := func(deployName, containerName, envName string) (string, bool) {
				deploy := &appsv1.Deployment{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: deployName, Namespace: targetNamespace}, deploy)).To(Succeed())
				container := findContainer(deploy, containerName)
				Expect(container).NotTo(BeNil())
				for _, env := range container.Env {
					if env.Name == envName {
						return env.Value, true
					}
				}
				return "", false
			}
			serviceContainers := []struct{ deploy, container string }{
				{np + nameRestService, nameRestServiceContainer},
				{flightResourceName, nameFlightServiceContainer},
			}

			reconcileUntilReady()

			for _, d := range serviceContainers {
				value, found := auditEnvOn(d.deploy, d.container, envAuditEnabled)
				Expect(found).To(BeTrue(), "expected default-on %s on %s", envAuditEnabled, d.deploy)
				Expect(value).To(Equal("true"))
			}

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			base := cr.DeepCopy()
			cr.Spec.Audit = &dchv1alpha1.Audit{Enabled: ptr.To(false), LogQueries: ptr.To(true)}
			Expect(k8sClient.Patch(ctx, cr, client.MergeFrom(base))).To(Succeed())

			reconcileUntilReady()

			for _, d := range serviceContainers {
				for _, envName := range []string{envAuditEnabled, envAuditLogQueries} {
					value, found := auditEnvOn(d.deploy, d.container, envName)
					Expect(found).To(BeTrue(), "expected explicit %s on %s", envName, d.deploy)
					Expect(value).To(Equal("false"), "unexpected %s on %s", envName, d.deploy)
				}
			}
		})

		It("should create services for rest and flight", func() {
			reconcileUntilReady()

			restSvc := &corev1.Service{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, restSvc)).To(Succeed())
			Expect(restSvc.Spec.Ports[0].Port).To(Equal(int32(8443)))

			flightSvc := &corev1.Service{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: flightResourceName, Namespace: targetNamespace}, flightSvc)).To(Succeed())
			Expect(flightSvc.Spec.Ports[0].Port).To(Equal(int32(8443)))
		})

		It("should set PlatformObject status fields", func() {
			reconcileUntilReady()

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())

			Expect(cr.Status.ObservedGeneration).To(Equal(cr.Generation))
			Expect(cr.Status.Distribution.Name).To(Equal("Standalone"))
			Expect(cr.Status.Distribution.Version).To(Equal(BuildVersion))
			Expect(cr.Status.Releases).To(HaveLen(2))
			Expect(cr.Status.Releases[0].Name).To(Equal("rest-service"))
			Expect(cr.Status.Releases[1].Name).To(Equal("flight-service"))
			Expect(cr.Status.HttpRoute).To(Equal(httpRouteResourceName(resourceName)))
		})

		It("should only set Ready when all deployments are available", func() {
			r := reconciler()
			req := reconcile.Request{NamespacedName: crKey}

			result, err := r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeNumerically(">", 0))

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.Phase).To(Equal("Progressing"))

			var ready *metav1.Condition
			for i := range cr.Status.Conditions {
				if cr.Status.Conditions[i].Type == "Ready" {
					ready = &cr.Status.Conditions[i]
					break
				}
			}
			Expect(ready).NotTo(BeNil())
			Expect(ready.Status).To(Equal(metav1.ConditionFalse))

			for _, name := range []string{np + nameRestService, flightResourceName} {
				simulateDeploymentReady(name)
			}
			result, err = r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.Phase).To(Equal(conditionTypeReady))

			ready = nil
			for i := range cr.Status.Conditions {
				if cr.Status.Conditions[i].Type == "Ready" {
					ready = &cr.Status.Conditions[i]
					break
				}
			}
			Expect(ready).NotTo(BeNil())
			Expect(ready.Status).To(Equal(metav1.ConditionTrue))
		})

		It("should report loss of deployment health and recover without a spec change", func() {
			reconcileUntilReady()
			var deployment appsv1.Deployment
			key := types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}
			Expect(k8sClient.Get(ctx, key, &deployment)).To(Succeed())
			deployment.Status.ReadyReplicas = 0
			deployment.Status.AvailableReplicas = 0
			Expect(k8sClient.Status().Update(ctx, &deployment)).To(Succeed())

			_, err := reconciler().Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())
			var cr dchv1alpha1.DataConnectService
			Expect(k8sClient.Get(ctx, crKey, &cr)).To(Succeed())
			Expect(cr.Status.Phase).To(Equal("Error"))
			Expect(cr.Status.Conditions).To(ContainElement(And(
				HaveField("Type", conditionTypeReady), HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "WaitingForDeployments"))))
			Expect(cr.Status.Conditions).To(ContainElement(And(
				HaveField("Type", conditionTypeDegraded), HaveField("Status", metav1.ConditionTrue))))

			By("staying degraded on the next pass while the outage continues")
			_, err = reconciler().Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, crKey, &cr)).To(Succeed())
			Expect(cr.Status.Phase).To(Equal("Error"))
			Expect(cr.Status.Conditions).To(ContainElement(And(
				HaveField("Type", conditionTypeDegraded), HaveField("Status", metav1.ConditionTrue))))

			simulateDeploymentReady(key.Name)
			_, err = reconciler().Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, crKey, &cr)).To(Succeed())
			Expect(cr.Status.Phase).To(Equal("Ready"))
			Expect(cr.Status.Conditions).To(ContainElement(And(
				HaveField("Type", conditionTypeDegraded), HaveField("Status", metav1.ConditionFalse))))
		})

		It("should reconcile deployment health events without waiting for the periodic resync", func() {
			reconcileUntilReady()
			manager, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme: k8sClient.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
			})
			Expect(err).NotTo(HaveOccurred())
			r := reconciler()
			r.Client = manager.GetClient()
			r.APIReader = manager.GetAPIReader()
			Expect(r.SetupWithManager(manager)).To(Succeed())
			managerCtx, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- manager.Start(managerCtx) }()
			defer func() {
				stop()
				Eventually(done, 10*time.Second).Should(Receive(BeNil()))
			}()
			Expect(manager.GetCache().WaitForCacheSync(managerCtx)).To(BeTrue())

			var deployment appsv1.Deployment
			key := client.ObjectKey{Name: flightResourceName, Namespace: targetNamespace}
			Expect(k8sClient.Get(ctx, key, &deployment)).To(Succeed())
			deployment.Status.ReadyReplicas = 0
			deployment.Status.AvailableReplicas = 0
			Expect(k8sClient.Status().Update(ctx, &deployment)).To(Succeed())
			Eventually(func() string {
				var cr dchv1alpha1.DataConnectService
				Expect(k8sClient.Get(ctx, crKey, &cr)).To(Succeed())
				return cr.Status.Phase
			}, 5*time.Second, 100*time.Millisecond).Should(Equal("Error"))

			simulateDeploymentReady(key.Name)
			Eventually(func() string {
				var cr dchv1alpha1.DataConnectService
				Expect(k8sClient.Get(ctx, crKey, &cr)).To(Succeed())
				return cr.Status.Phase
			}, 5*time.Second, 100*time.Millisecond).Should(Equal("Ready"))
		})

		It("should reject a second instance without changing shared RBAC or cleaning up the active instance", func() {
			reconcileUntilReady()
			var role rbacv1.ClusterRole
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: np + "read"}, &role)).To(Succeed())
			originalVersion := role.ResourceVersion
			other := &dchv1alpha1.DataConnectService{ObjectMeta: metav1.ObjectMeta{Name: "another-instance", Namespace: targetNamespace}}
			Expect(k8sClient.Create(ctx, other)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, other) })
			_, err := reconciler().Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(other)})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(other), other)).To(Succeed())
			Expect(other.Finalizers).NotTo(ContainElement(finalizerName))
			Expect(other.Status.Conditions).To(ContainElement(And(
				HaveField("Type", conditionTypeReady), HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "MultipleInstancesNotSupported"))))
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&role), &role)).To(Succeed())
			Expect(role.ResourceVersion).To(Equal(originalVersion))

			// An older controller may already have put a finalizer on a rejected
			// CR. Deleting it must not sweep built-in types or shared RBAC.
			controllerutil.AddFinalizer(other, finalizerName)
			Expect(k8sClient.Update(ctx, other)).To(Succeed())
			Expect(k8sClient.Delete(ctx, other)).To(Succeed())
			_, err = reconciler().Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(other)})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&role), &role)).To(Succeed())
			var types dchv1alpha1.InitDataConnectionTypeList
			Expect(k8sClient.List(ctx, &types, client.InNamespace(targetNamespace))).To(Succeed())
			Expect(types.Items).NotTo(BeEmpty())
			var claim rbacv1.ClusterRole
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: applicationClaimName}, &claim)).To(Succeed())
		})

		It("should set the CR as controller owner of created InitDataConnectionTypes", func() {
			_, err := reconciler().Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())

			var list dchv1alpha1.InitDataConnectionTypeList
			Expect(k8sClient.List(ctx, &list, client.InNamespace(targetNamespace))).To(Succeed())
			Expect(list.Items).NotTo(BeEmpty())
			for i := range list.Items {
				owner := metav1.GetControllerOf(&list.Items[i])
				Expect(owner).NotTo(BeNil(), "IDCT %s has no controller owner", list.Items[i].Name)
				Expect(owner.UID).To(Equal(cr.UID))
				Expect(owner.Kind).To(Equal("DataConnectService"))
			}
		})

		It("should add managed-by label to created resources", func() {
			reconcileUntilReady()

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, deploy)).To(Succeed())
			Expect(deploy.Labels).To(HaveKeyWithValue(labelManagedBy, managedByDCHService))
		})

		It("should use the default gateway name and namespace in both policies", func() {
			_, err := reconciler().Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())
			expectGatewayPolicy(defaultGatewayName, defaultGatewayNamespace)
		})

		It("should use explicit source namespaces for service ingress", func() {
			_, err := reconciler().Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())
			expectPolicyNamespace(np+nameRestService, 1, controllerNamespace)
			expectPolicyNamespace(flightResourceName, 0, targetNamespace)
		})

		It("should project Intermediate TLS defaults onto kube-rbac-proxy without the OpenShift config API", func() {
			// The envtest cluster is vanilla Kubernetes: the config.openshift.io
			// API is genuinely unavailable, so the profile resolution falls
			// back to Intermediate and the caller must still project hardened
			// TLS options onto the applied proxy deployment.
			reconcileUntilReady()

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, deploy)).To(Succeed())
			proxy := findContainer(deploy, nameKubeRbacProxy)
			Expect(proxy).NotTo(BeNil())

			Expect(slices.Contains(proxy.Args, "--tls-min-version=VersionTLS12")).To(BeTrue(),
				"expected the Intermediate minimum on kube-rbac-proxy without the OpenShift config API")
			Expect(slices.ContainsFunc(proxy.Args, func(arg string) bool {
				return strings.HasPrefix(arg, "--tls-cipher-suites=TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256")
			})).To(BeTrue(), "expected Intermediate cipher suites on kube-rbac-proxy")
		})

		It("should project the Intermediate TLS profile onto the flight-service configmap without the OpenShift config API", func() {
			// Caller-level fallback pin for the Flight listener: the envtest
			// cluster is vanilla Kubernetes, so profile resolution falls back
			// to Intermediate and the flight configmap must still carry the
			// projected policy for the rustls acceptor to enforce.
			reconcileUntilReady()

			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: flightResourceName + "-config", Namespace: targetNamespace}, cm)).To(Succeed())
			var flightConfigTOML map[string]any
			Expect(toml.Unmarshal([]byte(cm.Data["config.toml"]), &flightConfigTOML)).To(Succeed())
			tls, ok := flightConfigTOML["tls"].(map[string]any)
			Expect(ok).To(BeTrue(), "expected [tls] section in flight config")
			Expect(tls["min_version"]).To(Equal("VersionTLS12"))
			ciphers, ok := tls["ciphers"].([]any)
			Expect(ok).To(BeTrue(), "expected projected cipher suites in flight config")
			Expect(ciphers).To(ContainElement("TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"))
		})
	})

	Context("When global namespaces are labeled", func() {
		const (
			labelKey = "test.dataconnecthub.opendatahub.io/status-global"
			globalNS = "dcs-status-global"
		)

		setLabel := func(labeled bool) {
			ns := &corev1.Namespace{}
			ExpectWithOffset(1, k8sClient.Get(ctx, types.NamespacedName{Name: globalNS}, ns)).To(Succeed())
			if ns.Labels == nil {
				ns.Labels = map[string]string{}
			}
			if labeled {
				ns.Labels[labelKey] = globalNS
			} else {
				delete(ns.Labels, labelKey)
			}
			ExpectWithOffset(1, k8sClient.Update(ctx, ns)).To(Succeed())
		}

		restTenantIDs := func() []any {
			cm := &corev1.ConfigMap{}
			ExpectWithOffset(1, k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService + "-config", Namespace: targetNamespace}, cm)).To(Succeed())
			var config map[string]any
			ExpectWithOffset(1, toml.Unmarshal([]byte(cm.Data["config.toml"]), &config)).To(Succeed())
			section, ok := config["global-connection-types"].(map[string]any)
			ExpectWithOffset(1, ok).To(BeTrue(), "expected [global-connection-types] section in REST config")
			ids, ok := section["tenant-ids"].([]any)
			ExpectWithOffset(1, ok).To(BeTrue(), "expected tenant-ids list in REST config")
			return ids
		}

		BeforeEach(func() {
			globalNamespaceConfig = GlobalNamespaceConfig{Enabled: true, LabelKey: labelKey}
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: globalNS}}
			Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, ns))).To(Succeed())
			setLabel(true)
			createDatabaseSecret()
			Expect(k8sClient.Create(ctx, &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{Name: resourceName, Namespace: targetNamespace},
			})).To(Succeed())
		})

		AfterEach(func() {
			setLabel(false)
			globalNamespaceConfig = GlobalNamespaceConfig{}
			cleanupOperatorResources()
			deleteCR()
		})

		It("should record the global namespaces without making them global connection type tenants", func() {
			reconcileUntilReady()

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.GlobalTenants).To(Equal([]string{globalNS}))
			// Connection types in a global namespace stay scoped to it, so
			// connections in other tenants never reference them.
			Expect(restTenantIDs()).To(Equal([]any{targetNamespace}))

			setLabel(false)
			reconcileUntilReady()

			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.GlobalTenants).To(BeEmpty())
			Expect(restTenantIDs()).To(Equal([]any{targetNamespace}))
		})
	})

	Context("When reconciling with service overrides", func() {
		BeforeEach(func() {
			createDatabaseSecret()
			customReplicas := int32(3)
			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: targetNamespace,
				},
				Spec: dchv1alpha1.DataConnectServiceSpec{
					RestService: &dchv1alpha1.ServiceOverrides{
						Replicas: &customReplicas,
						Resources: &corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("200m"),
								corev1.ResourceMemory: resource.MustParse("512Mi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("2"),
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							},
						},
						Env: []corev1.EnvVar{
							{Name: "CUSTOM_VAR", Value: "custom-value"},
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		AfterEach(func() {
			cleanupOperatorResources()
			deleteCR()
		})

		It("should apply replicas overrides", func() {
			reconcileUntilReady()

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, deploy)).To(Succeed())
			restContainer := findContainer(deploy, nameRestServiceContainer)
			Expect(restContainer).NotTo(BeNil())
			Expect(*deploy.Spec.Replicas).To(Equal(int32(3)))
		})

		It("should apply resource overrides", func() {
			reconcileUntilReady()

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, deploy)).To(Succeed())
			restContainer := findContainer(deploy, nameRestServiceContainer)
			Expect(restContainer).NotTo(BeNil())
			Expect(restContainer.Resources.Requests.Cpu().String()).To(Equal("200m"))
		})

		It("should add custom env vars", func() {
			reconcileUntilReady()

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, deploy)).To(Succeed())

			envNames := make(map[string]string)
			restContainer := findContainer(deploy, nameRestServiceContainer)
			Expect(restContainer).NotTo(BeNil())
			for _, e := range restContainer.Env {
				envNames[e.Name] = e.Value
			}
			Expect(envNames).To(HaveKeyWithValue("CUSTOM_VAR", "custom-value"))
		})
	})

	Context("When tokenReviewAudiences is specified", func() {
		BeforeEach(func() {
			createDatabaseSecret()
			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: targetNamespace,
				},
				Spec: dchv1alpha1.DataConnectServiceSpec{
					TokenReviewAudiences: []string{
						"https://rh-oidc.s3.us-east-1.amazonaws.com/test-cluster-id",
					},
				},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		AfterEach(func() {
			cleanupOperatorResources()
			deleteCR()
		})

		It("should patch flight-service configmap with audiences", func() {
			reconcileUntilReady()

			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: flightResourceName + "-config", Namespace: targetNamespace}, cm)).To(Succeed())
			var flightConfigTOML map[string]any
			Expect(toml.Unmarshal([]byte(cm.Data["config.toml"]), &flightConfigTOML)).To(Succeed())
			auth, ok := flightConfigTOML["auth"].(map[string]any)
			Expect(ok).To(BeTrue(), "expected [auth] section in flight config")
			Expect(auth["token_review_audiences"]).To(Equal([]any{"https://rh-oidc.s3.us-east-1.amazonaws.com/test-cluster-id"}))
		})

		It("should set the trusted REST principal on the flight-service configmap", func() {
			// Only the platform REST service account may forward identity
			// headers, and only the platform flight configmap may trust them:
			// custom connector configs must never carry this key.
			reconcileUntilReady()

			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: flightResourceName + "-config", Namespace: targetNamespace}, cm)).To(Succeed())
			var flightConfigTOML map[string]any
			Expect(toml.Unmarshal([]byte(cm.Data["config.toml"]), &flightConfigTOML)).To(Succeed())
			auth, ok := flightConfigTOML["auth"].(map[string]any)
			Expect(ok).To(BeTrue(), "expected [auth] section in flight config")
			Expect(auth["trusted_rest_principal"]).
				To(Equal("system:serviceaccount:" + targetNamespace + ":" + np + nameRestService + "-sa"))
			Expect(auth).NotTo(HaveKey("allow_unauthenticated_readiness"))
		})

		It("should add --auth-token-audiences to kube-rbac-proxy", func() {
			reconcileUntilReady()

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, deploy)).To(Succeed())
			proxy := findContainer(deploy, "kube-rbac-proxy")
			Expect(proxy).NotTo(BeNil())

			Expect(slices.Contains(proxy.Args, "--auth-token-audiences=https://rh-oidc.s3.us-east-1.amazonaws.com/test-cluster-id")).
				To(BeTrue(), "expected --auth-token-audiences arg on kube-rbac-proxy")
		})
	})

	Context("When trace is specified", func() {
		const (
			exporter = "https://otel-collector.observability.svc:4317"
			caPath   = "/etc/tls/otel/ca.crt"
		)

		BeforeEach(func() {
			createDatabaseSecret()
			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: targetNamespace,
				},
				Spec: dchv1alpha1.DataConnectServiceSpec{
					Trace: &dchv1alpha1.Trace{
						Exporter:    exporter,
						Insecure:    ptr.To(false),
						Certificate: caPath,
					},
				},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		AfterEach(func() {
			cleanupOperatorResources()
			deleteCR()
		})

		It("should set the OTLP env vars on the rest-service and flight-service containers", func() {
			reconcileUntilReady()

			// Check rest-service
			restDeploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, restDeploy)).To(Succeed())
			restContainer := findContainer(restDeploy, nameRestServiceContainer)
			Expect(restContainer).NotTo(BeNil())
			Expect(restContainer.Env).To(ContainElements(
				corev1.EnvVar{Name: envOTLPEndpoint, Value: exporter},
				corev1.EnvVar{Name: envOTLPInsecure, Value: valueFalse},
				corev1.EnvVar{Name: envOTLPCertificate, Value: caPath},
			))

			// Check flight-service
			flightDeploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: flightResourceName, Namespace: targetNamespace}, flightDeploy)).To(Succeed())
			flightContainer := findContainer(flightDeploy, nameFlightServiceContainer)
			Expect(flightContainer).NotTo(BeNil())
			Expect(flightContainer.Env).To(ContainElements(
				corev1.EnvVar{Name: envOTLPEndpoint, Value: exporter},
				corev1.EnvVar{Name: envOTLPInsecure, Value: valueFalse},
				corev1.EnvVar{Name: envOTLPCertificate, Value: caPath},
			))
		})

		It("should not set the OTLP env vars on sidecar containers", func() {
			reconcileUntilReady()

			deploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, deploy)).To(Succeed())
			proxy := findContainer(deploy, nameKubeRbacProxy)
			Expect(proxy).NotTo(BeNil())
			for _, e := range proxy.Env {
				Expect(e.Name).NotTo(HavePrefix("OTEL_"))
			}
		})
	})

	Context("When trace is not specified", func() {
		BeforeEach(func() {
			createDatabaseSecret()
			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: targetNamespace,
				},
				Spec: dchv1alpha1.DataConnectServiceSpec{},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		AfterEach(func() {
			cleanupOperatorResources()
			deleteCR()
		})

		It("should not set the OTLP env vars on the service containers", func() {
			reconcileUntilReady()

			// Check rest-service
			restDeploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, restDeploy)).To(Succeed())
			restContainer := findContainer(restDeploy, nameRestServiceContainer)
			Expect(restContainer).NotTo(BeNil())
			for _, e := range restContainer.Env {
				Expect(e.Name).NotTo(HavePrefix("OTEL_"))
			}

			// Check flight-service
			flightDeploy := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: flightResourceName, Namespace: targetNamespace}, flightDeploy)).To(Succeed())
			flightContainer := findContainer(flightDeploy, nameFlightServiceContainer)
			Expect(flightContainer).NotTo(BeNil())
			for _, e := range flightContainer.Env {
				Expect(e.Name).NotTo(HavePrefix("OTEL_"))
			}
		})
	})

	Context("When database secret is missing", func() {
		BeforeEach(func() {
			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: targetNamespace,
				},
				Spec: dchv1alpha1.DataConnectServiceSpec{},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		AfterEach(func() {
			cleanupOperatorResources()
			deleteCR()
		})

		It("should set Degraded condition", func() {
			r := reconciler()
			req := reconcile.Request{NamespacedName: crKey}

			_, err := r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.Phase).To(Equal("Error"))

			var degraded *metav1.Condition
			for i := range cr.Status.Conditions {
				if cr.Status.Conditions[i].Type == conditionTypeDegraded {
					degraded = &cr.Status.Conditions[i]
					break
				}
			}
			Expect(degraded).NotTo(BeNil())
			Expect(degraded.Status).To(Equal(metav1.ConditionTrue))
			Expect(degraded.Reason).To(Equal("DatabaseSecretMissing"))
		})

		It("should not create service deployments", func() {
			r := reconciler()
			req := reconcile.Request{NamespacedName: crKey}

			_, err := r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			restDeploy := &appsv1.Deployment{}
			err = k8sClient.Get(ctx, types.NamespacedName{Name: np + nameRestService, Namespace: targetNamespace}, restDeploy)
			Expect(errors.IsNotFound(err)).To(BeTrue())

			flightDeploy := &appsv1.Deployment{}
			err = k8sClient.Get(ctx, types.NamespacedName{Name: flightResourceName, Namespace: targetNamespace}, flightDeploy)
			Expect(errors.IsNotFound(err)).To(BeTrue())
		})
	})

	Context("When CR is deleted", func() {
		It("should not error on reconcile", func() {
			_, err := reconciler().Reconcile(ctx, reconcile.Request{
				NamespacedName: types.NamespacedName{Name: "nonexistent", Namespace: targetNamespace},
			})
			Expect(err).NotTo(HaveOccurred())
		})
	})

	Context("Finalizer behavior", func() {
		BeforeEach(func() {
			createDatabaseSecret()
			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{Name: resourceName, Namespace: targetNamespace},
				Spec:       dchv1alpha1.DataConnectServiceSpec{},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		AfterEach(func() {
			cleanupOperatorResources()
			deleteCR()
		})

		It("should add finalizer on first reconcile", func() {
			r := reconciler()
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(cr, finalizerName)).To(BeTrue())
		})

		It("should remove finalizer on deletion", func() {
			r := reconciler()
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + "kube-rbac-proxy-auth-review"}, &rbacv1.ClusterRole{})).To(Succeed())
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: np + "kube-rbac-proxy-auth-review"}, &rbacv1.ClusterRoleBinding{})).To(Succeed())

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			var idcts dchv1alpha1.InitDataConnectionTypeList
			Expect(k8sClient.List(ctx, &idcts, client.InNamespace(targetNamespace))).To(Succeed())
			Expect(idcts.Items).NotTo(BeEmpty())
			// Simulate a seed created by a pre-owner-reference controller version.
			legacyIDCT := idcts.Items[0].DeepCopy()
			legacyIDCT.OwnerReferences = nil
			Expect(k8sClient.Update(ctx, legacyIDCT)).To(Succeed())
			Expect(k8sClient.Delete(ctx, cr)).To(Succeed())

			_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())

			err = k8sClient.Get(ctx, crKey, cr)
			Expect(errors.IsNotFound(err)).To(BeTrue())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: np + "kube-rbac-proxy-auth-review"}, &rbacv1.ClusterRole{})
			Expect(errors.IsNotFound(err)).To(BeTrue())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: np + "kube-rbac-proxy-auth-review"}, &rbacv1.ClusterRoleBinding{})
			Expect(errors.IsNotFound(err)).To(BeTrue())
			Expect(k8sClient.List(ctx, &idcts, client.InNamespace(targetNamespace))).To(Succeed())
			Expect(idcts.Items).To(BeEmpty())
			err = k8sClient.Get(ctx, client.ObjectKey{Name: applicationClaimName}, &rbacv1.ClusterRole{})
			Expect(errors.IsNotFound(err)).To(BeTrue())
		})

		It("should keep the finalizer when InitDataConnectionType deletion fails", func() {
			r := reconciler()
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(k8sClient.Delete(ctx, cr)).To(Succeed())

			r.Client = denyInitDataConnectionTypeDeletes{Client: k8sClient}
			_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).To(HaveOccurred())

			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(cr, finalizerName)).To(BeTrue())
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: applicationClaimName}, &rbacv1.ClusterRole{})).To(Succeed())
		})
	})

	Context("Platform version handshake", func() {
		BeforeEach(func() {
			createDatabaseSecret()
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      platformConfigName,
					Namespace: targetNamespace,
				},
				Data: map[string]string{
					"distribution.name":    "OpenDataHub",
					"distribution.version": "2.20.0",
					"platformVersion":      "2.20.0",
				},
			}
			Expect(k8sClient.Create(ctx, cm)).To(Succeed())

			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{Name: resourceName, Namespace: targetNamespace},
				Spec:       dchv1alpha1.DataConnectServiceSpec{},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		})

		AfterEach(func() {
			cleanupOperatorResources()
			deleteCR()
		})

		It("should include platform release when platformVersion is set in ConfigMap", func() {
			reconcileUntilReady()

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())

			Expect(cr.Status.Releases).To(HaveLen(3))

			var platRelease *dchv1alpha1.ReleaseStatus
			for i := range cr.Status.Releases {
				if cr.Status.Releases[i].Name == releasePlatform {
					platRelease = &cr.Status.Releases[i]
					break
				}
			}
			Expect(platRelease).NotTo(BeNil())
			Expect(platRelease.Version).To(Equal("2.20.0"))
		})

		It("should read distribution from ConfigMap", func() {
			reconcileUntilReady()

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())

			Expect(cr.Status.Distribution.Name).To(Equal("OpenDataHub"))
			Expect(cr.Status.Distribution.Version).To(Equal("2.20.0"))
		})

		It("should not advance platform version while not Ready", func() {
			r := reconciler()
			req := reconcile.Request{NamespacedName: crKey}

			_, err := r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			cr := &dchv1alpha1.DataConnectService{}
			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.Phase).NotTo(Equal(conditionTypeReady))

			var platRelease *dchv1alpha1.ReleaseStatus
			for i := range cr.Status.Releases {
				if cr.Status.Releases[i].Name == releasePlatform {
					platRelease = &cr.Status.Releases[i]
					break
				}
			}
			if platRelease != nil {
				Expect(platRelease.Version).To(Equal(""))
			}
		})
	})

	Context("Platform config gateway merge", func() {
		BeforeEach(func() {
			createDatabaseSecret()
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      platformConfigName,
					Namespace: targetNamespace,
				},
				Data: map[string]string{
					"distribution.name":    "Standalone",
					"distribution.version": "0.0.0",
					"gateway.name":         "custom-gateway",
					"gateway.namespace":    rhoaiGatewayNS,
				},
			}
			Expect(k8sClient.Create(ctx, cm)).To(Succeed())
		})

		AfterEach(func() {
			cleanupOperatorResources()
			deleteCR()
		})

		It("should use gateway config from ConfigMap when spec.gateway is not set", func() {
			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{Name: resourceName, Namespace: targetNamespace},
				Spec:       dchv1alpha1.DataConnectServiceSpec{},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())

			reconcileUntilReady()

			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.Gateway).NotTo(BeNil())
			Expect(cr.Status.Gateway.Name).To(Equal("custom-gateway"))
			Expect(cr.Status.Gateway.Namespace).To(Equal(rhoaiGatewayNS))
			expectGatewayPolicy("custom-gateway", rhoaiGatewayNS)

			cm := &corev1.ConfigMap{}
			key := types.NamespacedName{Name: platformConfigName, Namespace: targetNamespace}
			Expect(k8sClient.Get(ctx, key, cm)).To(Succeed())
			cm.Data["gateway.namespace"] = "updated-ns"
			Expect(k8sClient.Update(ctx, cm)).To(Succeed())
			_, err := reconciler().Reconcile(ctx, reconcile.Request{NamespacedName: crKey})
			Expect(err).NotTo(HaveOccurred())
			expectGatewayPolicy("custom-gateway", "updated-ns")
		})

		It("should prefer spec.gateway over ConfigMap gateway", func() {
			cr := &dchv1alpha1.DataConnectService{
				ObjectMeta: metav1.ObjectMeta{Name: resourceName, Namespace: targetNamespace},
				Spec: dchv1alpha1.DataConnectServiceSpec{
					Gateway: &dchv1alpha1.Gateway{
						Name:      "spec-gateway",
						Namespace: "spec-ns",
					},
				},
			}
			Expect(k8sClient.Create(ctx, cr)).To(Succeed())

			reconcileUntilReady()

			Expect(k8sClient.Get(ctx, crKey, cr)).To(Succeed())
			Expect(cr.Status.Gateway).NotTo(BeNil())
			Expect(cr.Status.Gateway.Name).To(Equal("spec-gateway"))
			Expect(cr.Status.Gateway.Namespace).To(Equal("spec-ns"))
			expectGatewayPolicy("spec-gateway", "spec-ns")
		})
	})
})

const (
	testOTLPEndpoint = "http://otel:4317"
	testEnvRustLog   = "RUST_LOG"
	testEnvRustWarn  = "warn"
)

var _ = Describe("traceEnv", func() {
	It("returns nil when trace is unset", func() {
		Expect(traceEnv(nil)).To(BeNil())
	})

	It("omits fields the CR leaves unset", func() {
		Expect(traceEnv(&dchv1alpha1.Trace{Exporter: testOTLPEndpoint})).To(Equal([]corev1.EnvVar{
			{Name: envOTLPEndpoint, Value: testOTLPEndpoint},
		}))
	})

	It("renders insecure=true as a string", func() {
		Expect(traceEnv(&dchv1alpha1.Trace{Insecure: ptr.To(true)})).To(Equal([]corev1.EnvVar{
			{Name: envOTLPInsecure, Value: valueTrue},
		}))
	})

	It("renders insecure=false rather than omitting it", func() {
		Expect(traceEnv(&dchv1alpha1.Trace{Insecure: ptr.To(false)})).To(Equal([]corev1.EnvVar{
			{Name: envOTLPInsecure, Value: valueFalse},
		}))
	})

	It("renders every field when all are set", func() {
		trace := &dchv1alpha1.Trace{
			Exporter:    "https://otel:4317",
			Insecure:    ptr.To(false),
			Certificate: "/etc/tls/otel/ca.crt",
		}
		Expect(traceEnv(trace)).To(Equal([]corev1.EnvVar{
			{Name: envOTLPEndpoint, Value: "https://otel:4317"},
			{Name: envOTLPInsecure, Value: valueFalse},
			{Name: envOTLPCertificate, Value: "/etc/tls/otel/ca.crt"},
		}))
	})
})

// newDeployment creates a test Deployment as an unstructured object.
func newDeployment(containers ...corev1.Container) *unstructured.Unstructured {
	deploy := &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: kindDeployment},
		ObjectMeta: metav1.ObjectMeta{Name: "svc"},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: containers}},
		},
	}
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(deploy)
	if err != nil {
		panic(err)
	}
	return &unstructured.Unstructured{Object: raw}
}

// envOf extracts the env vars from a named container in an unstructured Deployment.
func envOf(obj *unstructured.Unstructured, containerName string) []corev1.EnvVar {
	deploy := &appsv1.Deployment{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, deploy); err != nil {
		panic(err)
	}
	for _, c := range deploy.Spec.Template.Spec.Containers {
		if c.Name == containerName {
			return c.Env
		}
	}
	return nil
}

var _ = Describe("setDeploymentEnv", func() {

	endpoint := corev1.EnvVar{Name: envOTLPEndpoint, Value: testOTLPEndpoint}

	It("appends to a container with no env", func() {
		deploy := newDeployment(corev1.Container{Name: nameRestService})
		Expect(setDeploymentEnv([]*unstructured.Unstructured{deploy}, []corev1.EnvVar{endpoint}, nameRestService)).To(BeTrue())
		Expect(envOf(deploy, nameRestService)).To(Equal([]corev1.EnvVar{endpoint}))
	})

	It("preserves env vars already on the container", func() {
		existing := corev1.EnvVar{Name: testEnvRustLog, Value: "info"}
		deploy := newDeployment(corev1.Container{Name: nameRestService, Env: []corev1.EnvVar{existing}})
		Expect(setDeploymentEnv([]*unstructured.Unstructured{deploy}, []corev1.EnvVar{endpoint}, nameRestService)).To(BeTrue())
		Expect(envOf(deploy, nameRestService)).To(Equal([]corev1.EnvVar{existing, endpoint}))
	})

	It("overwrites a same-named env var declared on the container", func() {
		stale := corev1.EnvVar{Name: envOTLPEndpoint, Value: "http://old:4317"}
		deploy := newDeployment(corev1.Container{Name: nameRestService, Env: []corev1.EnvVar{stale}})
		Expect(setDeploymentEnv([]*unstructured.Unstructured{deploy}, []corev1.EnvVar{endpoint}, nameRestService)).To(BeTrue())
		Expect(envOf(deploy, nameRestService)).To(Equal([]corev1.EnvVar{endpoint}))
	})

	It("only touches the named containers", func() {
		deploy := newDeployment(
			corev1.Container{Name: nameRestService},
			corev1.Container{Name: nameKubeRbacProxy},
		)
		Expect(setDeploymentEnv([]*unstructured.Unstructured{deploy}, []corev1.EnvVar{endpoint}, nameRestService)).To(BeTrue())
		Expect(envOf(deploy, nameKubeRbacProxy)).To(BeEmpty())
	})

	It("reports false when no named container is present", func() {
		deploy := newDeployment(corev1.Container{Name: nameKubeRbacProxy})
		Expect(setDeploymentEnv([]*unstructured.Unstructured{deploy}, []corev1.EnvVar{endpoint}, nameRestService)).To(BeFalse())
	})
})

var _ = Describe("reconcileTraceEnv", func() {
	It("removes stale OTLP env vars when trace config is cleared", func() {
		staleInsecure := corev1.EnvVar{Name: envOTLPInsecure, Value: valueTrue}
		staleCert := corev1.EnvVar{Name: envOTLPCertificate, Value: "/old/ca.crt"}
		deploy := newDeployment(corev1.Container{
			Name: nameRestService,
			Env:  []corev1.EnvVar{staleInsecure, staleCert},
		})

		// Clear trace config (nil)
		Expect(reconcileTraceEnv([]*unstructured.Unstructured{deploy}, nil, nameRestService)).To(BeTrue())
		Expect(envOf(deploy, nameRestService)).To(BeEmpty())
	})

	It("removes stale OTLP env vars when trace fields are unset", func() {
		existing := corev1.EnvVar{Name: testEnvRustLog, Value: "info"}
		staleEndpoint := corev1.EnvVar{Name: envOTLPEndpoint, Value: "http://old:4317"}
		staleInsecure := corev1.EnvVar{Name: envOTLPInsecure, Value: valueTrue}
		deploy := newDeployment(corev1.Container{
			Name: nameRestService,
			Env:  []corev1.EnvVar{existing, staleEndpoint, staleInsecure},
		})

		// Only set exporter, insecure is unset
		trace := &dchv1alpha1.Trace{Exporter: testOTLPEndpoint}
		Expect(reconcileTraceEnv([]*unstructured.Unstructured{deploy}, trace, nameRestService)).To(BeTrue())

		// Should preserve non-OTLP env var, remove stale insecure, set new endpoint
		Expect(envOf(deploy, nameRestService)).To(Equal([]corev1.EnvVar{
			existing,
			{Name: envOTLPEndpoint, Value: testOTLPEndpoint},
		}))
	})

	It("sets all trace env vars when fully configured", func() {
		deploy := newDeployment(corev1.Container{Name: nameRestService})
		trace := &dchv1alpha1.Trace{
			Exporter:    testOTLPEndpoint,
			Insecure:    ptr.To(false),
			Certificate: "/etc/tls/ca.crt",
		}

		Expect(reconcileTraceEnv([]*unstructured.Unstructured{deploy}, trace, nameRestService)).To(BeTrue())
		Expect(envOf(deploy, nameRestService)).To(ConsistOf(
			corev1.EnvVar{Name: envOTLPEndpoint, Value: testOTLPEndpoint},
			corev1.EnvVar{Name: envOTLPInsecure, Value: valueFalse},
			corev1.EnvVar{Name: envOTLPCertificate, Value: "/etc/tls/ca.crt"},
		))
	})

	It("preserves non-OTLP env vars", func() {
		existing := []corev1.EnvVar{
			{Name: testEnvRustLog, Value: "debug"},
			{Name: "DATABASE_URL", Value: "postgres://..."},
		}
		deploy := newDeployment(corev1.Container{Name: nameRestService, Env: existing})
		trace := &dchv1alpha1.Trace{Exporter: testOTLPEndpoint}

		Expect(reconcileTraceEnv([]*unstructured.Unstructured{deploy}, trace, nameRestService)).To(BeTrue())
		env := envOf(deploy, nameRestService)
		Expect(env).To(ContainElements(existing))
		Expect(env).To(ContainElement(corev1.EnvVar{Name: envOTLPEndpoint, Value: testOTLPEndpoint}))
	})

	It("only touches named containers", func() {
		deploy := newDeployment(
			corev1.Container{Name: nameRestService},
			corev1.Container{Name: nameKubeRbacProxy},
		)
		trace := &dchv1alpha1.Trace{Exporter: testOTLPEndpoint}

		Expect(reconcileTraceEnv([]*unstructured.Unstructured{deploy}, trace, nameRestService)).To(BeTrue())
		Expect(envOf(deploy, nameRestService)).NotTo(BeEmpty())
		Expect(envOf(deploy, nameKubeRbacProxy)).To(BeEmpty())
	})
})

var _ = Describe("auditEnv", func() {
	It("returns AUDIT_ENABLED=true and AUDIT_LOG_QUERIES=false when audit is unset", func() {
		Expect(auditEnv(nil)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("returns AUDIT_ENABLED=true and AUDIT_LOG_QUERIES=false when enabled is unset", func() {
		Expect(auditEnv(&dchv1alpha1.Audit{})).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("returns AUDIT_ENABLED=false and AUDIT_LOG_QUERIES=false when disabled", func() {
		Expect(auditEnv(&dchv1alpha1.Audit{Enabled: ptr.To(false)})).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueFalse},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("returns AUDIT_ENABLED=true and AUDIT_LOG_QUERIES=false when enabled", func() {
		Expect(auditEnv(&dchv1alpha1.Audit{Enabled: ptr.To(true)})).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("returns AUDIT_ENABLED and AUDIT_LOG_QUERIES when both enabled", func() {
		Expect(auditEnv(&dchv1alpha1.Audit{Enabled: ptr.To(true), LogQueries: ptr.To(true)})).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueTrue},
		}))
	})

	It("returns AUDIT_LOG_QUERIES=false when logQueries is unset", func() {
		Expect(auditEnv(&dchv1alpha1.Audit{Enabled: ptr.To(true)})).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("returns AUDIT_LOG_QUERIES=false when logQueries is false", func() {
		Expect(auditEnv(&dchv1alpha1.Audit{Enabled: ptr.To(true), LogQueries: ptr.To(false)})).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("returns AUDIT_LOG_QUERIES=false when logQueries is enabled but audit is disabled", func() {
		Expect(auditEnv(&dchv1alpha1.Audit{Enabled: ptr.To(false), LogQueries: ptr.To(true)})).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueFalse},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})
})

var _ = Describe("reconcileAuditEnv", func() {
	It("sets AUDIT_ENABLED=true on both service containers when enabled", func() {
		deploy := newDeployment(
			corev1.Container{Name: nameRestServiceContainer},
			corev1.Container{Name: nameFlightServiceContainer},
		)
		audit := &dchv1alpha1.Audit{Enabled: ptr.To(true)}

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, audit, nameRestServiceContainer, nameFlightServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
		Expect(envOf(deploy, nameFlightServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("sets AUDIT_LOG_QUERIES=true on both service containers when logQueries is enabled", func() {
		deploy := newDeployment(
			corev1.Container{Name: nameRestServiceContainer},
			corev1.Container{Name: nameFlightServiceContainer},
		)
		audit := &dchv1alpha1.Audit{Enabled: ptr.To(true), LogQueries: ptr.To(true)}

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, audit, nameRestServiceContainer, nameFlightServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueTrue},
		}))
		Expect(envOf(deploy, nameFlightServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueTrue},
		}))
	})

	It("sets AUDIT_ENABLED=true and AUDIT_LOG_QUERIES=false by default when audit is nil", func() {
		deploy := newDeployment(
			corev1.Container{Name: nameRestServiceContainer},
			corev1.Container{Name: nameFlightServiceContainer},
		)

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, nil, nameRestServiceContainer, nameFlightServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
		Expect(envOf(deploy, nameFlightServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("sets AUDIT_ENABLED=false and AUDIT_LOG_QUERIES=false when disabled", func() {
		deploy := newDeployment(corev1.Container{Name: nameRestServiceContainer})
		audit := &dchv1alpha1.Audit{Enabled: ptr.To(false)}

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, audit, nameRestServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueFalse},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("replaces a stale AUDIT_ENABLED=true with false when toggled back to disabled", func() {
		existing := corev1.EnvVar{Name: testEnvRustLog, Value: testEnvRustWarn}
		stale := corev1.EnvVar{Name: envAuditEnabled, Value: valueTrue}
		deploy := newDeployment(corev1.Container{
			Name: nameRestServiceContainer,
			Env:  []corev1.EnvVar{existing, stale},
		})
		audit := &dchv1alpha1.Audit{Enabled: ptr.To(false)}

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, audit, nameRestServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			existing,
			{Name: envAuditEnabled, Value: valueFalse},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("replaces a stale AUDIT_LOG_QUERIES=true with false when logQueries is toggled back to disabled", func() {
		existing := corev1.EnvVar{Name: testEnvRustLog, Value: testEnvRustWarn}
		staleQueries := corev1.EnvVar{Name: envAuditLogQueries, Value: valueTrue}
		deploy := newDeployment(corev1.Container{
			Name: nameRestServiceContainer,
			Env:  []corev1.EnvVar{existing, staleQueries},
		})
		audit := &dchv1alpha1.Audit{Enabled: ptr.To(true), LogQueries: ptr.To(false)}

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, audit, nameRestServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			existing,
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("replaces stale audit env vars with explicit false values when audit is disabled", func() {
		existing := corev1.EnvVar{Name: testEnvRustLog, Value: testEnvRustWarn}
		stale := []corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueTrue},
		}
		deploy := newDeployment(corev1.Container{
			Name: nameRestServiceContainer,
			Env:  append([]corev1.EnvVar{existing}, stale...),
		})
		audit := &dchv1alpha1.Audit{Enabled: ptr.To(false), LogQueries: ptr.To(true)}

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, audit, nameRestServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			existing,
			{Name: envAuditEnabled, Value: valueFalse},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("updates an existing AUDIT_LOG_QUERIES rather than duplicating it", func() {
		deploy := newDeployment(corev1.Container{Name: nameRestServiceContainer})
		enabled := &dchv1alpha1.Audit{Enabled: ptr.To(true), LogQueries: ptr.To(true)}
		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, enabled, nameRestServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(HaveLen(2))

		queriesOff := &dchv1alpha1.Audit{Enabled: ptr.To(true), LogQueries: ptr.To(false)}
		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, queriesOff, nameRestServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("updates an existing AUDIT_ENABLED rather than duplicating it", func() {
		deploy := newDeployment(corev1.Container{Name: nameRestServiceContainer})
		enabled := &dchv1alpha1.Audit{Enabled: ptr.To(true)}
		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, enabled, nameRestServiceContainer)).To(BeTrue())

		disabled := &dchv1alpha1.Audit{Enabled: ptr.To(false)}
		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, disabled, nameRestServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueFalse},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("pins AUDIT_LOG_QUERIES=false so envFrom cannot enable query logging", func() {
		deploy := newDeployment(corev1.Container{
			Name: nameRestServiceContainer,
			EnvFrom: []corev1.EnvFromSource{{
				ConfigMapRef: &corev1.ConfigMapEnvSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "audit-override"},
				},
			}},
		})
		audit := &dchv1alpha1.Audit{Enabled: ptr.To(true)}

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, audit, nameRestServiceContainer)).To(BeTrue())
		// Container env takes precedence over envFrom, so the explicit
		// AUDIT_LOG_QUERIES=false neutralizes an AUDIT_LOG_QUERIES=true
		// supplied by the referenced ConfigMap.
		Expect(envOf(deploy, nameRestServiceContainer)).To(Equal([]corev1.EnvVar{
			{Name: envAuditEnabled, Value: valueTrue},
			{Name: envAuditLogQueries, Value: valueFalse},
		}))
	})

	It("preserves non-audit env vars", func() {
		existing := []corev1.EnvVar{
			{Name: testEnvRustLog, Value: "debug"},
			{Name: envOTLPEndpoint, Value: testOTLPEndpoint},
		}
		deploy := newDeployment(corev1.Container{Name: nameRestServiceContainer, Env: existing})
		audit := &dchv1alpha1.Audit{Enabled: ptr.To(true)}

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, audit, nameRestServiceContainer)).To(BeTrue())
		env := envOf(deploy, nameRestServiceContainer)
		Expect(env).To(ContainElements(existing))
		Expect(env).To(ContainElement(corev1.EnvVar{Name: envAuditEnabled, Value: valueTrue}))
		Expect(env).To(ContainElement(corev1.EnvVar{Name: envAuditLogQueries, Value: valueFalse}))
		Expect(env).To(HaveLen(4))
	})

	It("only touches named containers", func() {
		deploy := newDeployment(
			corev1.Container{Name: nameRestServiceContainer},
			corev1.Container{Name: nameKubeRbacProxy},
		)
		audit := &dchv1alpha1.Audit{Enabled: ptr.To(true)}

		Expect(reconcileAuditEnv([]*unstructured.Unstructured{deploy}, audit, nameRestServiceContainer)).To(BeTrue())
		Expect(envOf(deploy, nameRestServiceContainer)).NotTo(BeEmpty())
		Expect(envOf(deploy, nameKubeRbacProxy)).To(BeEmpty())
	})
})
