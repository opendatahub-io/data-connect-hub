//go:build e2e
// +build e2e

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

package support

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pelletier/go-toml/v2"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
	"github.com/opendatahub-io/data-connect-hub/dc-controller/test/utils"
)

const (
	// customConnectorEntry names the primary customConnectors entry exercised
	// by the suite.
	customConnectorEntry = "e2e-custom"

	// customConnectorEntryAlt names a second entry used by the multi-entry
	// specs.
	customConnectorEntryAlt = "e2e-custom-2"

	// sampleConnectorEntry names the entry used by the sample connector
	// spec. It is distinct from customConnectorEntry so the connection type
	// it registers (which the append-only REST API cannot delete) does not
	// shadow the rows the later specs verify.
	sampleConnectorEntry = "e2e-sample"

	// labelCustomConnectorKey marks resources belonging to a customConnectors
	// entry; mirrors the controller's unexported constant.
	labelCustomConnectorKey = "dataconnecthub.opendatahub.io/custom-connector"
)

// customConnectorEntryNames lists the entries the multi-entry specs create.
var customConnectorEntryNames = []string{customConnectorEntry, customConnectorEntryAlt}

// customConnectorSecretNames lists every entry whose TLS secret the suite may
// create, so the shared-state reset removes all of them.
var customConnectorSecretNames = []string{customConnectorEntry, customConnectorEntryAlt, sampleConnectorEntry}

// builtInFlightConnectorNames lists the connectors compiled into the standard
// Flight service image.
var builtInFlightConnectorNames = []string{
	"postgres", "sqlite", "s3", "milvus", "elasticsearch", "neo4j", "uri",
}

// customConnectorInstanceName returns the per-entry instance name the
// controller derives from the DataConnectService and entry names.
func customConnectorInstanceName(entryName string) string {
	return fmt.Sprintf("%s-%s", dcsName, entryName)
}

// AddCustomConnector adds a customConnectors entry to the DataConnectService,
// reusing the standard Flight image with every built-in connector disabled so
// discovery reports none and the registration does not collide with the default
// flight service's connector claims. It verifies the rendered deployment, the
// rendered configuration, the connection type registered through the
// InitDataConnectionType, and the flight service registration recorded by the
// REST service in the metadata database.
func (e *E2EFixture) AddCustomConnector(image string) {
	DeferCleanup(e.ResetCustomConnector)

	e.addCustomConnectorEntries(newCustomConnectorEntry(customConnectorEntry, image))

	e.assertCustomConnectorDeployment(customConnectorEntry, image)
	e.assertCustomConnectorConfig(customConnectorEntry)
	e.waitForCustomConnectorIDCTCompleted(customConnectorEntry)
	e.assertCustomConnectorRegistered(customConnectorEntry, customConnectorEntry, "HOST")
}

// RunSampleCustomConnector deploys the real sample connector image and verifies
// that its process starts, advertises the sample provider, registers with REST,
// and creates its connection type. The Kind suite does not install a Gateway
// implementation, so Gateway request routing is covered by environment-specific
// tests instead.
func (e *E2EFixture) RunSampleCustomConnector(image string) {
	DeferCleanup(e.ResetCustomConnector)

	entry := sampleCustomConnectorEntry(image)
	e.addCustomConnectorEntries(entry)

	e.assertCustomConnectorDeployment(sampleConnectorEntry, image)
	e.assertSampleConnectorCryptoBootstrapped(sampleConnectorEntry)
	e.assertSampleCustomConnectorConfig(sampleConnectorEntry)
	e.waitForSampleCustomConnectorIDCTCompleted(sampleConnectorEntry)
	e.assertCustomConnectorRegistered(sampleConnectorEntry, "sample", "URI")
	e.assertCustomConnectorProviderRegistered(sampleConnectorEntry, "sample")
}

// RemoveCustomConnector adds the customConnectors entry, removes it again, and
// verifies the controller deletes every Kubernetes resource it created for the
// entry and unregisters its flight service while the default deployments stay
// Ready. The connection type remains in the metadata database: the REST API
// cannot delete it, so re-adding the entry resolves to AlreadyExists.
func (e *E2EFixture) RemoveCustomConnector(image string) {
	DeferCleanup(e.ResetCustomConnector)

	By("adding the custom connector entry that the spec will remove")
	e.addCustomConnectorEntries(newCustomConnectorEntry(customConnectorEntry, image))
	e.assertCustomConnectorResourcesPresent(customConnectorEntry)

	By("removing the custom connector from the spec")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.CustomConnectors = nil
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for the removal to reconcile and become Ready")
	e.waitForDCSReadyGeneration(patched.Generation)

	e.assertCustomConnectorResourcesGone(customConnectorEntry)

	By("verifying the default flight deployment is unaffected")
	Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{Name: e.flightServiceName, Namespace: applicationNamespace},
		&appsv1.Deployment{})).To(Succeed())

	By("verifying the flight service registration was removed while the connection type remains")
	count, err := e.psqlCount("flight_services", customConnectorInstanceName(customConnectorEntry))
	Expect(err).NotTo(HaveOccurred())
	Expect(count).To(BeZero(), "expected the flight_services row for %s to be removed", customConnectorEntry)
	count, err = e.psqlCount("data_connection_types", customConnectorEntry)
	Expect(err).NotTo(HaveOccurred())
	Expect(count).To(Equal(1), "expected the data_connection_types row for %s to remain", customConnectorEntry)
}

// RunCustomConnectorsSideBySide deploys two customConnectors entries at once
// and verifies each gets its own isolated resource set, connection type, and
// flight service registration.
func (e *E2EFixture) RunCustomConnectorsSideBySide(image string) {
	DeferCleanup(e.ResetCustomConnector)

	By("adding two custom connector entries")
	e.addCustomConnectorEntries(
		newCustomConnectorEntry(customConnectorEntry, image),
		newCustomConnectorEntry(customConnectorEntryAlt, image),
	)

	for _, entryName := range customConnectorEntryNames {
		e.assertCustomConnectorDeployment(entryName, image)
		e.assertCustomConnectorConfig(entryName)
		e.waitForCustomConnectorIDCTCompleted(entryName)
		e.assertCustomConnectorRegistered(entryName, entryName, "HOST")
	}
}

// RemoveOneCustomConnector runs two customConnectors entries, removes only one
// of them, and verifies the controller deletes exactly the removed entry's
// resources while the surviving entry keeps running untouched.
func (e *E2EFixture) RemoveOneCustomConnector(image string) {
	DeferCleanup(e.ResetCustomConnector)

	By("adding two custom connector entries")
	e.addCustomConnectorEntries(
		newCustomConnectorEntry(customConnectorEntry, image),
		newCustomConnectorEntry(customConnectorEntryAlt, image),
	)
	e.assertCustomConnectorResourcesPresent(customConnectorEntry)
	e.assertCustomConnectorResourcesPresent(customConnectorEntryAlt)

	By(fmt.Sprintf("removing only the %s entry", customConnectorEntryAlt))
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		kept := make([]dchv1alpha1.CustomConnector, 0, len(dcs.Spec.CustomConnectors))
		for i := range dcs.Spec.CustomConnectors {
			if dcs.Spec.CustomConnectors[i].Name != customConnectorEntryAlt {
				kept = append(kept, dcs.Spec.CustomConnectors[i])
			}
		}
		dcs.Spec.CustomConnectors = kept
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for the removal to reconcile and become Ready")
	e.waitForDCSReadyGeneration(patched.Generation)

	e.assertCustomConnectorResourcesGone(customConnectorEntryAlt)

	By("verifying the surviving entry is unaffected")
	e.assertCustomConnectorDeployment(customConnectorEntry, image)
	e.assertCustomConnectorResourcesPresent(customConnectorEntry)

	By("verifying the removed entry's flight service registration was removed while the connection type remains")
	count, err := e.psqlCount("flight_services", customConnectorInstanceName(customConnectorEntryAlt))
	Expect(err).NotTo(HaveOccurred())
	Expect(count).To(BeZero(), "expected the flight_services row for %s to be removed", customConnectorEntryAlt)
	count, err = e.psqlCount("data_connection_types", customConnectorEntryAlt)
	Expect(err).NotTo(HaveOccurred())
	Expect(count).To(Equal(1), "expected the data_connection_types row for %s to remain", customConnectorEntryAlt)
}

// ReconcileCustomConnectorReplicas scales a custom connector through
// serviceConfig.replicas and verifies the deployment follows.
func (e *E2EFixture) ReconcileCustomConnectorReplicas(image string) {
	DeferCleanup(e.ResetCustomConnector)

	e.addCustomConnectorEntries(newCustomConnectorEntry(customConnectorEntry, image))

	By("scaling the custom connector through serviceConfig")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.CustomConnectors[0].ServiceConfig.Replicas = ptr.To(int32(2))
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for the scale change to reconcile and become Ready")
	e.waitForDCSReadyGeneration(patched.Generation)

	By("verifying the custom connector deployment scaled to two replicas")
	deployment := &appsv1.Deployment{}
	key := types.NamespacedName{
		Name:      "dch-" + customConnectorInstanceName(customConnectorEntry),
		Namespace: applicationNamespace,
	}
	Eventually(func(g Gomega) {
		g.Expect(e.k8sClient.Get(e.ctx, key, deployment)).To(Succeed())
		g.Expect(deployment.Spec.Replicas).NotTo(BeNil())
		g.Expect(*deployment.Spec.Replicas).To(Equal(int32(2)))
		g.Expect(deployment.Status.ReadyReplicas).To(Equal(int32(2)))
	}, 5*time.Minute, 2*time.Second).Should(Succeed())
}

// RestoreDeletedCustomConnectorDeployment deletes a custom connector
// deployment out-of-band and verifies the controller recreates it from the
// rendered manifests, restoring the DataConnectService to Ready.
func (e *E2EFixture) RestoreDeletedCustomConnectorDeployment(image string) {
	DeferCleanup(e.ResetCustomConnector)

	patched := e.addCustomConnectorEntries(newCustomConnectorEntry(customConnectorEntry, image))

	By("deleting the custom connector deployment out-of-band")
	deleted := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name:      "dch-" + customConnectorInstanceName(customConnectorEntry),
		Namespace: applicationNamespace,
	}}
	Expect(e.k8sClient.Delete(e.ctx, deleted)).To(Succeed())

	By("waiting for the controller to recreate the deployment")
	recreated := &appsv1.Deployment{}
	Eventually(func(g Gomega) {
		g.Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{
			Name:      deleted.Name,
			Namespace: applicationNamespace,
		}, recreated)).To(Succeed())
		g.Expect(recreated.DeletionTimestamp).To(BeNil())
		g.Expect(recreated.Labels).To(HaveKeyWithValue(labelCustomConnectorKey, customConnectorEntry))
		g.Expect(recreated.Spec.Template.Spec.Containers).NotTo(BeEmpty())
		g.Expect(recreated.Spec.Template.Spec.Containers[0].Image).To(Equal(image))
		g.Expect(deploymentReady(recreated)).To(BeTrue())
	}, 5*time.Minute, 2*time.Second).Should(Succeed())

	By("waiting for the DataConnectService to settle back to Ready")
	e.waitForDCSReadyGeneration(patched.Generation)
}

// CustomConnectorConnectionTypeIsOneShot changes the connectionType of an
// already-registered custom connector and verifies the registered connection
// type is not resynced: the InitDataConnectionType pipeline is one-shot, so
// connection type changes require removing and re-adding the entry (plus a
// REST-side delete of the stale type).
func (e *E2EFixture) CustomConnectorConnectionTypeIsOneShot(image string) {
	DeferCleanup(e.ResetCustomConnector)

	e.addCustomConnectorEntries(newCustomConnectorEntry(customConnectorEntry, image))
	e.waitForCustomConnectorIDCTCompleted(customConnectorEntry)

	By("changing the connectionType of the registered entry")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		ct := dcs.Spec.CustomConnectors[0].ConnectionType
		ct.Description = ptr.To("updated after registration")
		ct.CredentialsFields = append(ct.CredentialsFields, dchv1alpha1.CredentialsField{
			Name: "PORT", Label: "Port", Required: true, Type: "string",
		})
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for the change to reconcile and become Ready")
	e.waitForDCSReadyGeneration(patched.Generation)

	By("verifying the registered connection type is not resynced")
	idct := &dchv1alpha1.InitDataConnectionType{}
	Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{
		Name:      customConnectorInstanceName(customConnectorEntry),
		Namespace: applicationNamespace,
	}, idct)).To(Succeed())
	Expect(idct.Spec.CredentialsFields).To(HaveLen(1),
		"the connection type is one-shot: later connectionType changes must not be resynced")
	Expect(idct.Spec.Description).To(BeNil())
}

// newCustomConnectorEntry builds a customConnectors entry that reuses the
// standard Flight image with every built-in connector disabled, so discovery
// reports none and the registration does not collide with the default flight
// service's connector claims.
func newCustomConnectorEntry(name, image string) dchv1alpha1.CustomConnector {
	disabled := false
	connectors := make([]dchv1alpha1.ConnectorConfig, 0, len(builtInFlightConnectorNames))
	for _, connector := range builtInFlightConnectorNames {
		connectors = append(connectors, dchv1alpha1.ConnectorConfig{Name: connector, Enabled: &disabled})
	}
	return dchv1alpha1.CustomConnector{
		Name:  name,
		Image: image,
		ServiceConfig: &dchv1alpha1.CustomConnectorServiceConfig{
			// The image is kind-loaded under a fake tag; Always (the
			// production default) would fail to pull it.
			ImagePullPolicy: ptr.To(corev1.PullIfNotPresent),
			Connectors:      connectors,
		},
		ConnectionType: &dchv1alpha1.CustomConnectionType{
			Name:     name,
			Provider: name,
			CredentialsFields: []dchv1alpha1.CredentialsField{
				{Name: "HOST", Label: "Host", Required: true, Type: "string"},
			},
		},
	}
}

func sampleCustomConnectorEntry(image string) dchv1alpha1.CustomConnector {
	// Mirrors the connectionType documented in docs/user-guide/custom-connector.md
	// so the suite exercises the same CR shape end users deploy.
	return dchv1alpha1.CustomConnector{
		Name:  sampleConnectorEntry,
		Image: image,
		ServiceConfig: &dchv1alpha1.CustomConnectorServiceConfig{
			ImagePullPolicy: ptr.To(corev1.PullIfNotPresent),
		},
		ConnectionType: &dchv1alpha1.CustomConnectionType{
			Name:        sampleConnectorEntry,
			Provider:    "sample",
			Label:       ptr.To("Sample"),
			Description: ptr.To("Sample custom connector"),
			CredentialsFields: []dchv1alpha1.CredentialsField{
				{Name: "URI", Label: "Connection URI", Required: true, Type: "string"},
			},
		},
	}
}

// addCustomConnectorEntries creates the TLS secrets the custom Flight
// deployments mount, patches the DataConnectService with the entries, and
// waits until it reports Ready. Ready reflects the built-in services; the
// custom connector deployments register independently, so the specs that
// follow poll for per-entry readiness and registration. Re-adding an entry
// whose resources were removed before is supported: the registration and
// connection type idempotently resolve to conflict on the REST side.
func (e *E2EFixture) addCustomConnectorEntries(entries ...dchv1alpha1.CustomConnector) *dchv1alpha1.DataConnectService {
	for i := range entries {
		e.createCustomConnectorTLS(entries[i].Name)
	}

	By("patching the DataConnectService with the custom connectors")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.CustomConnectors = entries
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for the custom connectors to reconcile and become Ready")
	e.waitForDCSReadyGeneration(patched.Generation)
	return patched
}

// createCustomConnectorTLS creates the TLS secret the entry's Flight
// deployment mounts. The secret is owned by the suite rather than the
// controller: clear any leftover from an earlier spec before recreating it.
func (e *E2EFixture) createCustomConnectorTLS(entryName string) {
	instanceName := customConnectorInstanceName(entryName)
	serviceName := fmt.Sprintf("dch-%s", instanceName)

	By(fmt.Sprintf("creating the TLS secret for the %s flight service", entryName))
	tlsSecret, err := e.serviceCA.tlsSecret(instanceName+"-tls", applicationNamespace,
		serviceName,
		fmt.Sprintf("%s.%s", serviceName, applicationNamespace),
		fmt.Sprintf("%s.%s.svc", serviceName, applicationNamespace),
		fmt.Sprintf("%s.%s.svc.cluster.local", serviceName, applicationNamespace),
	)
	Expect(err).NotTo(HaveOccurred())
	if err := e.k8sClient.Delete(e.ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name:      tlsSecret.Name,
		Namespace: tlsSecret.Namespace,
	}}); err != nil && !apierrors.IsNotFound(err) {
		Expect(err).NotTo(HaveOccurred(), "failed to delete a leftover custom connector TLS secret")
	}
	Expect(e.k8sClient.Create(e.ctx, tlsSecret)).To(Succeed())
}

// assertCustomConnectorResourcesPresent verifies that the complete resource
// set of the entry exists before it is removed, so the removal assertions
// cannot pass vacuously.
func (e *E2EFixture) assertCustomConnectorResourcesPresent(entryName string) {
	By(fmt.Sprintf("verifying the %s resources are present", entryName))
	key := types.NamespacedName{Name: "dch-" + customConnectorInstanceName(entryName), Namespace: applicationNamespace}
	Expect(e.k8sClient.Get(e.ctx, key, &appsv1.Deployment{})).To(Succeed())
	Expect(e.k8sClient.Get(e.ctx, key, &corev1.Service{})).To(Succeed())
	Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{Name: key.Name + "-config", Namespace: applicationNamespace}, &corev1.ConfigMap{})).To(Succeed())
	Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{Name: key.Name + "-sa", Namespace: applicationNamespace}, &corev1.ServiceAccount{})).To(Succeed())
	policy := &networkingv1.NetworkPolicy{}
	Expect(e.k8sClient.Get(e.ctx, key, policy)).To(Succeed())

	// The default Flight service pods discover this instance's connectors,
	// so the NetworkPolicy must admit them on the Flight port.
	var discoveryRule *networkingv1.NetworkPolicyIngressRule
	for i := range policy.Spec.Ingress {
		r := policy.Spec.Ingress[i]
		if len(r.From) == 1 && r.From[0].PodSelector != nil && r.From[0].NamespaceSelector != nil &&
			r.From[0].PodSelector.MatchLabels["app.kubernetes.io/name"] == dcsName+"-flight" {
			discoveryRule = &policy.Spec.Ingress[i]
			break
		}
	}
	Expect(discoveryRule).NotTo(BeNil(), "expected an ingress rule admitting the default Flight service pods")
	Expect(discoveryRule.From[0].NamespaceSelector.MatchLabels).To(HaveKeyWithValue("kubernetes.io/metadata.name", applicationNamespace))
	Expect(discoveryRule.Ports).To(HaveLen(1))
	Expect(discoveryRule.Ports[0].Protocol).NotTo(BeNil())
	Expect(*discoveryRule.Ports[0].Protocol).To(Equal(corev1.ProtocolTCP))
	Expect(discoveryRule.Ports[0].Port.IntVal).To(Equal(int32(8443)))
	Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{Name: key.Name + "-auth-delegator"}, &rbacv1.ClusterRoleBinding{})).To(Succeed())
	Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{
		Name:      customConnectorInstanceName(entryName),
		Namespace: applicationNamespace,
	}, &dchv1alpha1.InitDataConnectionType{})).To(Succeed())
}

// assertCustomConnectorResourcesGone verifies the controller deleted every
// resource of the removed entry: by name for the known set, and by label for
// anything the controller rendered with the custom-connector label.
func (e *E2EFixture) assertCustomConnectorResourcesGone(entryName string) {
	By(fmt.Sprintf("verifying the %s resources are gone", entryName))
	key := types.NamespacedName{Name: "dch-" + customConnectorInstanceName(entryName), Namespace: applicationNamespace}
	Eventually(func(g Gomega) {
		g.Expect(e.k8sClient.Get(e.ctx, key, &appsv1.Deployment{})).To(HaveOccurred())
		g.Expect(e.k8sClient.Get(e.ctx, key, &corev1.Service{})).To(HaveOccurred())
		g.Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{Name: key.Name + "-config", Namespace: applicationNamespace}, &corev1.ConfigMap{})).To(HaveOccurred())
		g.Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{Name: key.Name + "-sa", Namespace: applicationNamespace}, &corev1.ServiceAccount{})).To(HaveOccurred())
		g.Expect(e.k8sClient.Get(e.ctx, key, &networkingv1.NetworkPolicy{})).To(HaveOccurred())
		g.Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{Name: key.Name + "-auth-delegator"}, &rbacv1.ClusterRoleBinding{})).To(HaveOccurred())
		g.Expect(e.k8sClient.Get(e.ctx, types.NamespacedName{
			Name:      customConnectorInstanceName(entryName),
			Namespace: applicationNamespace,
		}, &dchv1alpha1.InitDataConnectionType{})).To(HaveOccurred())

		// Label sweep: the controller identifies entry resources by the
		// custom-connector label, so nothing carrying it must survive.
		for _, list := range []client.ObjectList{
			&appsv1.DeploymentList{},
			&corev1.ServiceList{},
			&corev1.ConfigMapList{},
			&corev1.ServiceAccountList{},
			&networkingv1.NetworkPolicyList{},
			&dchv1alpha1.InitDataConnectionTypeList{},
		} {
			g.Expect(e.k8sClient.List(e.ctx, list,
				client.InNamespace(applicationNamespace),
				client.MatchingLabels{labelCustomConnectorKey: entryName})).To(Succeed())
			g.Expect(meta.LenList(list)).To(BeZero(), "expected no labeled %T after removal", list)
		}
		bindings := &rbacv1.ClusterRoleBindingList{}
		g.Expect(e.k8sClient.List(e.ctx, bindings,
			client.MatchingLabels{labelCustomConnectorKey: entryName})).To(Succeed())
		g.Expect(bindings.Items).To(BeEmpty())
	}, 2*time.Minute, 2*time.Second).Should(Succeed())
}

// assertCustomConnectorDeployment verifies the entry's deployment runs the
// entry image under the custom-connector label and is ready.
func (e *E2EFixture) assertCustomConnectorDeployment(entryName, image string) {
	By(fmt.Sprintf("verifying the %s deployment", entryName))
	deployment := &appsv1.Deployment{}
	key := types.NamespacedName{Name: "dch-" + customConnectorInstanceName(entryName), Namespace: applicationNamespace}
	Eventually(func(g Gomega) {
		g.Expect(e.k8sClient.Get(e.ctx, key, deployment)).To(Succeed())
		g.Expect(deploymentReady(deployment)).To(BeTrue())
	}, 5*time.Minute, 2*time.Second).Should(Succeed())

	Expect(deployment.Spec.Template.Spec.Containers).NotTo(BeEmpty())
	Expect(deployment.Spec.Template.Spec.Containers[0].Image).To(Equal(image))
	Expect(deployment.Spec.Template.Spec.Containers[0].Name).To(Equal("flight-server"))
	Expect(deployment.Labels).To(HaveKeyWithValue(labelCustomConnectorKey, entryName))
}

// assertSampleConnectorCryptoBootstrapped verifies the deployed sample image
// installs the OpenSSL-backed rustls provider. The image is built from the
// checked-out repository sources, so this proves end to end that the sample
// binary bootstraps the same FIPS crypto provider as the default flight
// service: the startup log records the provider the process installed.
func (e *E2EFixture) assertSampleConnectorCryptoBootstrapped(entryName string) {
	By("verifying the sample flight service bootstraps the OpenSSL-backed crypto provider")
	deployment := "deployment/dch-" + customConnectorInstanceName(entryName)
	Eventually(func(g Gomega) {
		cmd := exec.Command("kubectl", "logs", deployment, "-n", applicationNamespace, "--tail=200")
		logs, err := utils.Run(cmd)
		g.Expect(err).NotTo(HaveOccurred(), "failed to fetch the sample flight service logs")
		g.Expect(logs).To(ContainSubstring("installed OpenSSL-backed rustls crypto provider"))
	}, 2*time.Minute, 5*time.Second).Should(Succeed())
}

// deploymentReady reports whether the deployment's ready replicas match its
// desired replicas.
func deploymentReady(deployment *appsv1.Deployment) bool {
	return deployment.Spec.Replicas != nil &&
		deployment.Status.ReadyReplicas == *deployment.Spec.Replicas
}

// assertCustomConnectorConfig verifies the entry's rendered configuration.
func (e *E2EFixture) assertCustomConnectorConfig(entryName string) {
	By(fmt.Sprintf("verifying the %s rendered configuration", entryName))
	config := &corev1.ConfigMap{}
	key := types.NamespacedName{
		Name:      "dch-" + customConnectorInstanceName(entryName) + "-config",
		Namespace: applicationNamespace,
	}
	Expect(e.k8sClient.Get(e.ctx, key, config)).To(Succeed())

	var parsed struct {
		Auth                  map[string]any            `toml:"auth"`
		GlobalConnectionTypes map[string]any            `toml:"global-connection-types"`
		Connectors            map[string]map[string]any `toml:"connectors"`
	}
	Expect(toml.Unmarshal([]byte(config.Data["config.toml"]), &parsed)).To(Succeed())

	// The REST service readiness-checks the custom connector without a token,
	// so its config allows unauthenticated readiness and never carries the
	// forwarded-identity trust reserved for the platform flight service.
	Expect(parsed.Auth["allow_unauthenticated_readiness"]).To(BeTrue())
	Expect(parsed.Auth).NotTo(HaveKey("trusted_rest_principal"))

	Expect(parsed.GlobalConnectionTypes["tenant-ids"]).To(ContainElement(applicationNamespace))

	// Built-in connectors are disabled so the registration claims none of the
	// connectors the default flight service already registered.
	for _, name := range builtInFlightConnectorNames {
		Expect(parsed.Connectors).To(HaveKey(name), "expected [connectors.%s] in custom connector config", name)
		Expect(parsed.Connectors[name]["enabled"]).To(BeFalse(), "expected [connectors.%s] enabled=false", name)
	}
	Expect(parsed.Connectors["default"]["enabled"]).To(BeTrue())
}

func (e *E2EFixture) assertSampleCustomConnectorConfig(entryName string) {
	By(fmt.Sprintf("verifying the %s sample connector configuration", entryName))
	config := &corev1.ConfigMap{}
	key := types.NamespacedName{
		Name:      "dch-" + customConnectorInstanceName(entryName) + "-config",
		Namespace: applicationNamespace,
	}
	Expect(e.k8sClient.Get(e.ctx, key, config)).To(Succeed())

	var parsed struct {
		Auth                  map[string]any            `toml:"auth"`
		GlobalConnectionTypes map[string]any            `toml:"global-connection-types"`
		Connectors            map[string]map[string]any `toml:"connectors"`
	}
	Expect(toml.Unmarshal([]byte(config.Data["config.toml"]), &parsed)).To(Succeed())
	Expect(parsed.Auth["allow_unauthenticated_readiness"]).To(BeTrue())
	Expect(parsed.Auth).NotTo(HaveKey("trusted_rest_principal"))
	Expect(parsed.GlobalConnectionTypes["tenant-ids"]).To(ContainElement(applicationNamespace))
	Expect(parsed.Connectors).To(HaveKey("default"))
}

// waitForCustomConnectorIDCTCompleted waits for the entry's connection type to
// be registered through its InitDataConnectionType. Completed registers the
// type; AlreadyExists means an earlier spec already registered the same type
// name (the REST API is append-only), which is equally terminal.
func (e *E2EFixture) waitForCustomConnectorIDCTCompleted(entryName string) {
	By(fmt.Sprintf("waiting for the %s connection type to be registered", entryName))
	idct := &dchv1alpha1.InitDataConnectionType{}
	key := types.NamespacedName{
		Name:      customConnectorInstanceName(entryName),
		Namespace: applicationNamespace,
	}
	Eventually(func(g Gomega) {
		g.Expect(e.k8sClient.Get(e.ctx, key, idct)).To(Succeed())
		g.Expect(idct.Status.Phase).To(BeElementOf("Completed", "AlreadyExists"),
			"InitDataConnectionType did not complete: %+v", idct.Status)
	}, 5*time.Minute, 2*time.Second).Should(Succeed())

	Expect(idct.Spec.Name).To(Equal(entryName))
	Expect(idct.Spec.Provider).To(Equal(entryName))
	Expect(idct.Spec.CredentialsFields).To(HaveLen(1))
}

func (e *E2EFixture) waitForSampleCustomConnectorIDCTCompleted(entryName string) {
	By(fmt.Sprintf("waiting for the %s sample connection type to be registered", entryName))
	idct := &dchv1alpha1.InitDataConnectionType{}
	key := types.NamespacedName{
		Name:      customConnectorInstanceName(entryName),
		Namespace: applicationNamespace,
	}
	Eventually(func(g Gomega) {
		g.Expect(e.k8sClient.Get(e.ctx, key, idct)).To(Succeed())
		g.Expect(idct.Status.Phase).To(BeElementOf("Completed", "AlreadyExists"),
			"InitDataConnectionType did not complete: %+v", idct.Status)
	}, 5*time.Minute, 2*time.Second).Should(Succeed())

	Expect(idct.Spec.Name).To(Equal(entryName))
	Expect(idct.Spec.Provider).To(Equal("sample"))
	Expect(idct.Spec.Label).To(Equal(ptr.To("Sample")))
	Expect(idct.Spec.Description).To(Equal(ptr.To("Sample custom connector")))
	Expect(idct.Spec.CredentialsFields).To(HaveLen(1))
	uri := idct.Spec.CredentialsFields[0]
	Expect(uri.Name).To(Equal("URI"))
	Expect(uri.Label).To(Equal("Connection URI"))
	Expect(uri.Required).To(BeTrue())
	Expect(uri.Type).To(Equal("string"))
}

// assertCustomConnectorRegistered verifies the entry's flight service
// registration and connection type in the metadata database. The connection
// type check matches the persisted provider and required credentials field,
// not just the row name: earlier specs leave append-only rows behind, and a
// stale row from a differently-shaped entry must not pass for this one.
func (e *E2EFixture) assertCustomConnectorRegistered(entryName, provider, credentialsField string) {
	instanceName := customConnectorInstanceName(entryName)
	By(fmt.Sprintf("verifying the %s flight service registration in the metadata database", entryName))
	Eventually(func(g Gomega) {
		count, err := e.psqlCount("flight_services", instanceName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(count).To(Equal(1), "expected one flight_services row for %s", instanceName)
	}, 2*time.Minute, 5*time.Second).Should(Succeed())

	By(fmt.Sprintf("verifying the %s connection type in the metadata database", entryName))
	Eventually(func(g Gomega) {
		count, err := e.psqlCountForQuery(fmt.Sprintf(
			"SELECT count(*) FROM data_connection_types WHERE data->'resource'->>'name' = '%s' "+
				"AND data->'resource'->>'provider' = '%s' "+
				"AND jsonb_array_length(data->'resource'->'credentials_fields') = 1 "+
				"AND data->'resource'->'credentials_fields'->0->>'name' = '%s'",
			entryName, provider, credentialsField))
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(count).To(Equal(1), "expected one data_connection_types row for %s with provider %s and the %s field",
			entryName, provider, credentialsField)
	}, 2*time.Minute, 5*time.Second).Should(Succeed())
}

func (e *E2EFixture) assertCustomConnectorProviderRegistered(entryName, provider string) {
	instanceName := customConnectorInstanceName(entryName)
	By(fmt.Sprintf("verifying that %s advertises the %s provider", instanceName, provider))
	Eventually(func(g Gomega) {
		count, err := e.psqlCountForQuery(
			fmt.Sprintf("SELECT count(*) FROM flight_services WHERE data->'resource'->>'name' = '%s' AND data->'resource'->'supported_connectors' ? '%s'", instanceName, provider),
		)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(count).To(Equal(1), "expected one Flight service advertising provider %s", provider)
	}, 2*time.Minute, 5*time.Second).Should(Succeed())
}

// ResetCustomConnector removes the custom connector entries if any are still
// present, deletes the suite-owned TLS secrets, and waits for the
// DataConnectService to settle, restoring the shared state for later specs.
func (e *E2EFixture) ResetCustomConnector() {
	current := &dchv1alpha1.DataConnectService{}
	// A transient lookup failure must not silently skip the entry reset: the
	// next spec would inherit the entries and fail its DCS patch on the
	// generation check. Only a missing DataConnectService skips it; the
	// suite-owned TLS secrets are deleted either way.
	Eventually(func(g Gomega) {
		err := e.k8sClient.Get(e.ctx, e.dcsKey, current)
		if apierrors.IsNotFound(err) {
			return
		}
		g.Expect(err).NotTo(HaveOccurred(), "failed to read the DataConnectService during cleanup")
	}, 2*time.Minute, 2*time.Second).Should(Succeed())

	if len(current.Spec.CustomConnectors) > 0 {
		patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
			dcs.Spec.CustomConnectors = nil
		})
		e.waitForDCSObservedGeneration(patched.Generation)
		e.waitForDCSReadyGeneration(patched.Generation)
	}

	// The TLS secrets are created by the suite rather than the controller.
	for _, entryName := range customConnectorSecretNames {
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name:      customConnectorInstanceName(entryName) + "-tls",
			Namespace: applicationNamespace,
		}}
		if err := e.k8sClient.Delete(e.ctx, secret); err != nil && !apierrors.IsNotFound(err) {
			Expect(err).NotTo(HaveOccurred(), "failed to delete the custom connector TLS secret")
		}
	}
}

// psqlCount returns the number of rows in the given table whose data column
// carries the given resource name.
func (e *E2EFixture) psqlCount(table, resourceName string) (int, error) {
	return e.psqlQueryCount(fmt.Sprintf(
		"SELECT count(*) FROM %s WHERE data->'resource'->>'name' = '%s'",
		table, resourceName,
	))
}

func (e *E2EFixture) psqlCountForQuery(query string) (int, error) {
	return e.psqlQueryCount(query)
}

// psqlQueryCount runs a count query against the test postgres deployment.
// utils.Run merges stderr into the output, and kubectl exec emits a
// container-defaulting warning for multi-container deployments unless the
// container is pinned, so the count is read from the last non-empty line.
func (e *E2EFixture) psqlQueryCount(query string) (int, error) {
	cmd := exec.Command("kubectl", "exec", "-n", applicationNamespace,
		"-c", "postgresql",
		"deployment/"+postgresName, "--",
		"env", "PGPASSWORD="+e.postgresPassword,
		"psql", "-U", postgresUser, "-d", postgresDatabase, "-t", "-A", "-c", query)
	output, err := utils.Run(cmd)
	if err != nil {
		return 0, fmt.Errorf("psql query failed (%s): %w", query, err)
	}
	countStr := ""
	for _, line := range strings.Split(output, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			countStr = trimmed
		}
	}
	count, err := strconv.Atoi(countStr)
	if err != nil {
		return 0, fmt.Errorf("unexpected psql output %q: %w", output, err)
	}
	return count, nil
}

// waitForDCSReadyGeneration waits for the DataConnectService to observe the
// expected generation and report Ready. Unlike waitForDCSReady it does not
// assert replica counts, so it is independent of earlier replica specs.
func (e *E2EFixture) waitForDCSReadyGeneration(expectedGeneration int64) {
	Eventually(func(g Gomega) {
		current := &dchv1alpha1.DataConnectService{}
		if err := e.k8sClient.Get(e.ctx, e.dcsKey, current); err != nil {
			g.Expect(err).NotTo(HaveOccurred())
			return
		}
		g.Expect(current.Status.ObservedGeneration).To(Equal(expectedGeneration))
		g.Expect(current.Status.Phase).To(Equal("Ready"),
			"DataConnectService status: %+v", current.Status)

		ready := false
		for _, condition := range current.Status.Conditions {
			if condition.Type == "Ready" && condition.Status == "True" {
				ready = true
			}
		}
		g.Expect(ready).To(BeTrue())
	}, 5*time.Minute, 2*time.Second).Should(Succeed())
}
