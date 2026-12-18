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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pelletier/go-toml/v2"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

// CreateDataConnectService creates the service and waits for its initial Ready status.
func (e *E2EFixture) CreateDataConnectService() {
	initialRestReplicas := int32(1)
	By("creating the DataConnectService")
	dcs := &dchv1alpha1.DataConnectService{
		ObjectMeta: metav1.ObjectMeta{Name: dcsName, Namespace: applicationNamespace},
		Spec: dchv1alpha1.DataConnectServiceSpec{
			RestService: &dchv1alpha1.ServiceOverrides{
				Replicas: &initialRestReplicas,
				// The e2e suite builds and kind-loads this image locally under a fake
				// tag rather than pushing it to a real registry, so Always (the
				// production default, needed for disconnected-mirror freshness) would
				// fail to pull it on every attempt.
				ImagePullPolicy: ptr.To(corev1.PullIfNotPresent),
			},
			FlightService: &dchv1alpha1.FlightServiceConfig{},
		},
	}
	Expect(e.k8sClient.Create(e.ctx, dcs)).To(Succeed())
	Expect(dcs.UID).NotTo(BeEmpty())

	By("providing the REST service CA to the REST pod")
	flightCAKey := types.NamespacedName{Name: "dch-service-ca-bundle", Namespace: applicationNamespace}
	var flightCA *corev1.ConfigMap
	Eventually(func(g Gomega) {
		flightCA = &corev1.ConfigMap{}
		g.Expect(e.k8sClient.Get(e.ctx, flightCAKey, flightCA)).To(Succeed())
	}, 2*time.Minute, time.Second).Should(Succeed())
	flightCABase := flightCA.DeepCopy()
	if flightCA.Data == nil {
		flightCA.Data = make(map[string]string)
	}
	flightCA.Data["service-ca.crt"] = string(e.serviceCA.certificatePEM)
	Expect(e.k8sClient.Patch(e.ctx, flightCA, client.MergeFrom(flightCABase))).To(Succeed())

	By("waiting for the initial reconcile to become Ready")
	e.waitForDCSReady(dcs.Generation, initialRestReplicas, 1)
}

// ReconcileRESTReplicas patches the REST replica count and verifies reconciliation.
func (e *E2EFixture) ReconcileRESTReplicas(replicas int32) {
	By("patching REST replicas")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.RestService.Replicas = &replicas
	})

	By("waiting for the REST replica change to reconcile and become Ready")
	e.waitForDCSReady(patched.Generation, replicas, 1)
}

// ReconcileFlightReplicas patches the Flight replica count and verifies reconciliation.
func (e *E2EFixture) ReconcileFlightReplicas(replicas int32) {
	By("patching Flight replicas")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.FlightService.Replicas = &replicas
	})

	By("waiting for the Flight replica change to reconcile and become Ready")
	e.waitForDCSReady(patched.Generation, 2, replicas)
}

// DisableFlightConnector disables the named connector and verifies its rendered configuration.
func (e *E2EFixture) DisableFlightConnector(name string) {
	disabled := false
	e.ReconcileFlightConnectorConfig(
		[]dchv1alpha1.ConnectorConfig{{Name: name, Enabled: &disabled}},
		map[string]map[string]any{
			name:      {"enabled": false},
			"default": defaultFlightConnectorSettings(),
		},
	)
}

// OverrideFlightConnectorDefaults overrides the named connector's timeout defaults and verifies the rendered config.
func (e *E2EFixture) OverrideFlightConnectorDefaults(name string) {
	enabled := true
	e.ReconcileFlightConnectorConfig(
		[]dchv1alpha1.ConnectorConfig{{
			Name:              name,
			Enabled:           &enabled,
			ConnectionTimeout: &metav1.Duration{Duration: 45 * time.Second},
			RequestTimeout:    &metav1.Duration{Duration: 90 * time.Second},
			ReadTimeout:       &metav1.Duration{Duration: 75 * time.Second},
		}},
		map[string]map[string]any{
			name: {
				"enabled":                 true,
				"connection_timeout_secs": int64(45),
				"request_timeout_secs":    int64(90),
				"read_timeout_secs":       int64(75),
			},
			"default": defaultFlightConnectorSettings(),
		},
	)
}

// DisableFlightConnectorRequestTimeout disables the named connector's statement
// execution cap via requestTimeout: 0s (supported for the postgres and sqlite
// connectors) and verifies the rendered config.
func (e *E2EFixture) DisableFlightConnectorRequestTimeout(name string) {
	enabled := true
	e.ReconcileFlightConnectorConfig(
		[]dchv1alpha1.ConnectorConfig{{
			Name:           name,
			Enabled:        &enabled,
			RequestTimeout: &metav1.Duration{Duration: 0},
		}},
		map[string]map[string]any{
			name: {
				"enabled":              true,
				"request_timeout_secs": int64(0),
			},
			"default": defaultFlightConnectorSettings(),
		},
	)
}

// ConfigureURIOriginPolicy applies an administrator URI destination policy and
// verifies that it is rendered into the Flight configuration.
func (e *E2EFixture) ConfigureURIOriginPolicy(allowedOrigins []string, allowAllOrigins bool) {
	DeferCleanup(e.ResetFlightConnectorConfig)
	allowAll := allowAllOrigins
	connector := dchv1alpha1.ConnectorConfig{
		Name:            "uri",
		Enabled:         ptr.To(true),
		AllowAllOrigins: &allowAll,
	}
	if allowedOrigins != nil {
		connector.AllowedOrigins = allowedOrigins
	}

	expectedURI := map[string]any{
		"enabled":           true,
		"allow_all_origins": allowAllOrigins,
	}
	if allowedOrigins != nil {
		expectedOrigins := make([]any, len(allowedOrigins))
		for i, origin := range allowedOrigins {
			expectedOrigins[i] = origin
		}
		expectedURI["allowed_origins"] = expectedOrigins
	}

	e.ReconcileFlightConnectorConfig(
		[]dchv1alpha1.ConnectorConfig{connector},
		map[string]map[string]any{
			"uri":     expectedURI,
			"default": defaultFlightConnectorSettings(),
		},
	)
}

func defaultFlightConnectorSettings() map[string]any {
	return map[string]any{
		"enabled":                 true,
		"connection_timeout_secs": int64(10),
		"request_timeout_secs":    int64(30),
		"read_timeout_secs":       int64(30),
	}
}

// ReconcileFlightConnectorConfig applies connector overrides and checks the rendered Flight config.
func (e *E2EFixture) ReconcileFlightConnectorConfig(
	connectors []dchv1alpha1.ConnectorConfig,
	expected map[string]map[string]any,
) {
	DeferCleanup(e.ResetFlightConnectorConfig)
	// Set Recreate before the config patch: switching a Deployment to
	// Recreate mid-rollout can deadlock it at the surge pod count, because
	// the deployment controller never scales the new ReplicaSet back up.
	e.useRecreateFlightDeploymentStrategy()
	By("patching Flight connector configuration")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.FlightService.Connectors = connectors
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for connector configuration to reconcile and become Ready")
	e.waitForDCSReady(patched.Generation, 2, 2)
	e.assertFlightConnectorConfig(expected)
}

// ResetFlightConnectorConfig restores the default connector configuration and Flight deployment strategy.
func (e *E2EFixture) ResetFlightConnectorConfig() {
	current := &dchv1alpha1.DataConnectService{}
	err := e.k8sClient.Get(e.ctx, e.dcsKey, current)
	if apierrors.IsNotFound(err) {
		// Tolerate cleanups running after the cluster teardown (see ResetAudit).
		return
	}
	Expect(err).To(Succeed())
	if current.Spec.FlightService != nil && len(current.Spec.FlightService.Connectors) > 0 {
		By("restoring default Flight connector configuration")
		e.useRecreateFlightDeploymentStrategy()
		patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
			dcs.Spec.FlightService.Connectors = nil
		})
		e.waitForDCSObservedGeneration(patched.Generation)
		e.waitForDCSReady(patched.Generation, 2, 2)
	}
	e.restoreFlightDeploymentStrategy()
}

// AssertAuditEnabled verifies that AUDIT_ENABLED=true and
// AUDIT_LOG_QUERIES=false are set explicitly on both service containers
// (the default state when the CR has no audit section).
func (e *E2EFixture) AssertAuditEnabled() {
	By("verifying AUDIT_ENABLED=true on the service containers")
	e.assertAuditEnvOnContainers(true, false)
}

// EnableAudit patches spec.audit.enabled=true and verifies reconciliation.
func (e *E2EFixture) EnableAudit() {
	// See ReconcileFlightConnectorConfig for why Recreate is set before the patch.
	e.useRecreateFlightDeploymentStrategy()
	By("enabling audit logging")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.Audit = &dchv1alpha1.Audit{Enabled: ptr.To(true)}
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for the audit change to reconcile and become Ready")
	e.waitForDCSReady(patched.Generation, 2, 2)
	e.assertAuditEnvOnContainers(true, false)
}

// EnableAuditQueryLogging patches spec.audit.logQueries=true and verifies
// reconciliation.
func (e *E2EFixture) EnableAuditQueryLogging() {
	// See ReconcileFlightConnectorConfig for why Recreate is set before the patch.
	e.useRecreateFlightDeploymentStrategy()
	By("enabling audit query logging")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.Audit = &dchv1alpha1.Audit{Enabled: ptr.To(true), LogQueries: ptr.To(true)}
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for the audit change to reconcile and become Ready")
	e.waitForDCSReady(patched.Generation, 2, 2)
	e.assertAuditEnvOnContainers(true, true)
}

// debugDumpAuditState dumps audit-related cluster state for offline diagnosis.
func (e *E2EFixture) debugDumpAuditState(stage string) {
	dir := os.Getenv("DCH_E2E_DEBUG_DUMP")
	if dir == "" {
		return
	}
	Expect(os.MkdirAll(dir, 0o755)).To(Succeed())
	dumps := [][]string{
		{"get", "dataconnectservice", dcsName, "-n", applicationNamespace, "-o", "yaml"},
		{"get", "deployment", restDeploymentName, "-n", applicationNamespace, "-o", "yaml"},
		{"get", "deployment", e.flightServiceName, "-n", applicationNamespace, "-o", "yaml"},
		{"get", "events", "-n", applicationNamespace, "--sort-by=.lastTimestamp"},
		{"logs", "-n", "dc-controller-system", "deployment/" + managerDeployment, "--tail=400"},
	}
	for _, args := range dumps {
		out, _ := exec.Command("kubectl", args...).CombinedOutput()
		name := stage + "-" + strings.Join(args[1:len(args)-1], "-")
		name = strings.NewReplacer("/", "_", ":", "_").Replace(name) + ".txt"
		_ = os.WriteFile(filepath.Join(dir, name), out, 0o644)
	}
}

// DisableAudit patches spec.audit.enabled=false and verifies reconciliation.
// logQueries stays set to verify it is subordinate to enabled.
func (e *E2EFixture) DisableAudit() {
	e.debugDumpAuditState("before-disable")
	// See ReconcileFlightConnectorConfig for why Recreate is set before the patch.
	e.useRecreateFlightDeploymentStrategy()
	By("disabling audit logging")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.Audit = &dchv1alpha1.Audit{Enabled: ptr.To(false), LogQueries: ptr.To(true)}
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for the audit change to reconcile and become Ready")
	e.waitForDCSReady(patched.Generation, 2, 2)
	e.debugDumpAuditState("after-disable")
	e.assertAuditEnvOnContainers(false, false)
}

// ResetAudit restores default audit logging (enabled, no query logging)
// and the Flight deployment strategy.
func (e *E2EFixture) ResetAudit() {
	current := &dchv1alpha1.DataConnectService{}
	// A failed spec in the ordered suite defers cleanups to the end of the
	// run, after the cluster teardown; the CR may already be gone.
	err := e.k8sClient.Get(e.ctx, e.dcsKey, current)
	if apierrors.IsNotFound(err) {
		return
	}
	Expect(err).To(Succeed())
	if current.Spec.Audit != nil {
		By("restoring default audit logging")
		e.useRecreateFlightDeploymentStrategy()
		patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
			dcs.Spec.Audit = nil
		})
		e.waitForDCSObservedGeneration(patched.Generation)
		e.waitForDCSReady(patched.Generation, 2, 2)
	}
	e.restoreFlightDeploymentStrategy()
}

// AssertEnvFromCannotEnableQueryLogging wires a ConfigMap that sets
// AUDIT_LOG_QUERIES=true into both service containers via envFrom and
// verifies the controller's explicit AUDIT_LOG_QUERIES=false wins:
// container env takes precedence over envFrom, so spec.audit.logQueries
// stays the only way to turn on query logging.
func (e *E2EFixture) AssertEnvFromCannotEnableQueryLogging() {
	DeferCleanup(e.ResetEnvFromAuditOverride)
	// See ReconcileFlightConnectorConfig for why Recreate is set before the patch.
	e.useRecreateFlightDeploymentStrategy()

	By("creating a ConfigMap that enables query logging via envFrom")
	override := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: envFromAuditOverrideName, Namespace: applicationNamespace},
		Data:       map[string]string{"AUDIT_LOG_QUERIES": "true"},
	}
	Expect(e.k8sClient.Create(e.ctx, override)).To(Succeed())

	By("wiring the ConfigMap into both service containers via envFrom")
	patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
		dcs.Spec.Audit = &dchv1alpha1.Audit{Enabled: ptr.To(true)}
		envFrom := []corev1.EnvFromSource{{
			ConfigMapRef: &corev1.ConfigMapEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: envFromAuditOverrideName},
			},
		}}
		dcs.Spec.RestService.EnvFrom = envFrom
		dcs.Spec.FlightService.EnvFrom = envFrom
	})

	e.waitForDCSObservedGeneration(patched.Generation)

	By("waiting for the envFrom change to reconcile and become Ready")
	e.waitForDCSReady(patched.Generation, 2, 2)

	By("verifying the explicit audit env overrides the envFrom ConfigMap")
	e.assertAuditEnvOnContainers(true, false)
}

// ResetEnvFromAuditOverride removes the envFrom ConfigMap wiring and the
// ConfigMap itself, restoring the pre-scenario state.
func (e *E2EFixture) ResetEnvFromAuditOverride() {
	current := &dchv1alpha1.DataConnectService{}
	err := e.k8sClient.Get(e.ctx, e.dcsKey, current)
	if apierrors.IsNotFound(err) {
		// Tolerate cleanups running after the cluster teardown (see ResetAudit).
		return
	}
	Expect(err).To(Succeed())
	if (current.Spec.RestService != nil && len(current.Spec.RestService.EnvFrom) > 0) ||
		(current.Spec.FlightService != nil && len(current.Spec.FlightService.EnvFrom) > 0) {
		By("removing the envFrom ConfigMap wiring")
		e.useRecreateFlightDeploymentStrategy()
		patched := e.patchDCS(func(dcs *dchv1alpha1.DataConnectService) {
			if dcs.Spec.RestService != nil {
				dcs.Spec.RestService.EnvFrom = nil
			}
			if dcs.Spec.FlightService != nil {
				dcs.Spec.FlightService.EnvFrom = nil
			}
		})
		e.waitForDCSObservedGeneration(patched.Generation)

		By("waiting for the envFrom removal to reconcile and become Ready")
		e.waitForDCSReady(patched.Generation, 2, 2)
	}
	e.restoreFlightDeploymentStrategy()

	override := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: envFromAuditOverrideName, Namespace: applicationNamespace},
	}
	Expect(client.IgnoreNotFound(e.k8sClient.Delete(e.ctx, override))).To(Succeed())
}

// assertAuditEnvOnContainers asserts the audit environment variables'
// explicit values on the rest-server and flight-server containers. Both
// variables are always rendered explicitly (container env takes
// precedence over envFrom), so each must be present with the expected
// value. The deployment spec can lag the Ready/observedGeneration gates
// by a reconcile, so settle instead of failing on the first read.
func (e *E2EFixture) assertAuditEnvOnContainers(wantEnabled, wantLogQueries bool) {
	deployments := map[string]string{
		restDeploymentName:  "rest-server",
		e.flightServiceName: "flight-server",
	}
	wanted := map[string]bool{
		"AUDIT_ENABLED":     wantEnabled,
		"AUDIT_LOG_QUERIES": wantLogQueries,
	}
	Eventually(func(g Gomega) {
		for deploymentName, containerName := range deployments {
			deployment := &appsv1.Deployment{}
			deploymentKey := types.NamespacedName{Name: deploymentName, Namespace: applicationNamespace}
			g.Expect(e.k8sClient.Get(e.ctx, deploymentKey, deployment)).To(Succeed())
			for name, wantTrue := range wanted {
				expected := "false"
				if wantTrue {
					expected = "true"
				}
				value, found := auditEnvOf(deployment, containerName, name)
				g.Expect(found).To(BeTrue(), "expected %s on %s in %s", name, containerName, deploymentName)
				g.Expect(value).To(Equal(expected), "unexpected %s on %s in %s", name, containerName, deploymentName)
			}
		}
	}, 1*time.Minute, 1*time.Second).Should(Succeed())
}

// auditEnvOf returns the value of the named environment variable on the
// named container.
func auditEnvOf(deployment *appsv1.Deployment, containerName, name string) (string, bool) {
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if container.Name != containerName {
			continue
		}
		for _, env := range container.Env {
			if env.Name == name {
				return env.Value, true
			}
		}
	}
	return "", false
}

func (e *E2EFixture) waitForDCSObservedGeneration(generation int64) {
	Eventually(func(g Gomega) {
		observed := &dchv1alpha1.DataConnectService{}
		if err := e.k8sClient.Get(e.ctx, e.dcsKey, observed); err != nil {
			g.Expect(err).NotTo(HaveOccurred())
			return
		}
		g.Expect(observed.Status.ObservedGeneration).To(Equal(generation))
	}, 5*time.Minute, 2*time.Second).Should(Succeed())
}

func (e *E2EFixture) useRecreateFlightDeploymentStrategy() {
	By("using a Recreate rollout for the single-node Kind Flight deployment")
	flightDeployment := &appsv1.Deployment{}
	flightDeploymentKey := types.NamespacedName{Name: e.flightServiceName, Namespace: applicationNamespace}
	Expect(e.k8sClient.Get(e.ctx, flightDeploymentKey, flightDeployment)).To(Succeed())
	if e.originalFlightDeploymentStrategy == nil {
		e.originalFlightDeploymentStrategy = flightDeployment.Spec.Strategy.DeepCopy()
	}
	if flightDeployment.Spec.Strategy.Type == appsv1.RecreateDeploymentStrategyType {
		return
	}
	flightDeploymentBase := flightDeployment.DeepCopy()
	flightDeployment.Spec.Strategy = appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}
	Expect(e.k8sClient.Patch(e.ctx, flightDeployment, client.MergeFrom(flightDeploymentBase))).To(Succeed())
}

func (e *E2EFixture) restoreFlightDeploymentStrategy() {
	if e.originalFlightDeploymentStrategy == nil {
		return
	}

	flightDeployment := &appsv1.Deployment{}
	flightDeploymentKey := types.NamespacedName{Name: e.flightServiceName, Namespace: applicationNamespace}
	err := e.k8sClient.Get(e.ctx, flightDeploymentKey, flightDeployment)
	if apierrors.IsNotFound(err) {
		// Tolerate cleanups running after the application namespace is gone.
		e.originalFlightDeploymentStrategy = nil
		return
	}
	Expect(err).To(Succeed())
	flightDeploymentBase := flightDeployment.DeepCopy()
	flightDeployment.Spec.Strategy = *e.originalFlightDeploymentStrategy.DeepCopy()
	Expect(e.k8sClient.Patch(e.ctx, flightDeployment, client.MergeFrom(flightDeploymentBase))).To(Succeed())
	e.originalFlightDeploymentStrategy = nil
}

func (e *E2EFixture) assertFlightConnectorConfig(expected map[string]map[string]any) {
	By("verifying the rendered Flight connector configuration")
	flightConfig := &corev1.ConfigMap{}
	flightConfigKey := types.NamespacedName{Name: e.flightServiceName + "-config", Namespace: applicationNamespace}
	Expect(e.k8sClient.Get(e.ctx, flightConfigKey, flightConfig)).To(Succeed())
	var parsedConfig struct {
		Connectors map[string]map[string]any `toml:"connectors"`
	}
	Expect(toml.Unmarshal([]byte(flightConfig.Data["config.toml"]), &parsedConfig)).To(Succeed())
	for name, expectedValues := range expected {
		connector, found := parsedConfig.Connectors[name]
		Expect(found).To(BeTrue(), "expected [connectors.%s] in Flight config.toml", name)
		for key, expectedValue := range expectedValues {
			Expect(connector).To(HaveKey(key), "expected %q in [connectors.%s]", key, name)
			Expect(connector[key]).To(Equal(expectedValue), "unexpected %q in [connectors.%s]", key, name)
		}
	}
}

func (e *E2EFixture) patchDCS(update func(*dchv1alpha1.DataConnectService)) *dchv1alpha1.DataConnectService {
	current := &dchv1alpha1.DataConnectService{}
	Expect(e.k8sClient.Get(e.ctx, e.dcsKey, current)).To(Succeed())
	base := current.DeepCopy()
	update(current)
	Expect(e.k8sClient.Patch(e.ctx, current, client.MergeFrom(base))).To(Succeed())

	patched := &dchv1alpha1.DataConnectService{}
	Expect(e.k8sClient.Get(e.ctx, e.dcsKey, patched)).To(Succeed())
	Expect(patched.Generation).To(BeNumerically(">", base.Generation))
	return patched
}

func (e *E2EFixture) waitForDCSReady(expectedGeneration int64, expectedRestReplicas, expectedFlightReplicas int32) {
	Eventually(func(g Gomega) {
		current := &dchv1alpha1.DataConnectService{}
		if err := e.k8sClient.Get(e.ctx, e.dcsKey, current); err != nil {
			g.Expect(err).NotTo(HaveOccurred())
			return
		}
		g.Expect(current.Status.ObservedGeneration).To(Equal(expectedGeneration))
		g.Expect(current.Status.Phase).To(Equal("Ready"))

		readyCondition := false
		provisioningSucceeded := false
		for _, condition := range current.Status.Conditions {
			if condition.Type == "Ready" && condition.Status == metav1.ConditionTrue {
				readyCondition = true
			}
			if condition.Type == "ProvisioningSucceeded" && condition.Status == metav1.ConditionTrue {
				provisioningSucceeded = true
			}
		}
		g.Expect(readyCondition).To(BeTrue())
		g.Expect(provisioningSucceeded).To(BeTrue())

		for deploymentName, replicas := range map[string]int32{
			restDeploymentName:  expectedRestReplicas,
			e.flightServiceName: expectedFlightReplicas,
		} {
			deployment := &appsv1.Deployment{}
			deploymentKey := types.NamespacedName{Name: deploymentName, Namespace: applicationNamespace}
			if err := e.k8sClient.Get(e.ctx, deploymentKey, deployment); err != nil {
				g.Expect(err).NotTo(HaveOccurred())
				continue
			}
			g.Expect(deployment.Spec.Replicas).NotTo(BeNil())
			if deployment.Spec.Replicas != nil {
				g.Expect(*deployment.Spec.Replicas).To(Equal(replicas))
			}
			g.Expect(deployment.Status.ReadyReplicas).To(Equal(replicas))
		}
	}, 5*time.Minute, 2*time.Second).Should(Succeed())
}
