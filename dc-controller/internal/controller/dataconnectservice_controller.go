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
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
	kustypes "sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/yaml"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
	platformtls "github.com/opendatahub-io/odh-platform-utilities/framework/tls"
)

const (
	defaultGatewayName      = "odh-gateway"
	defaultGatewayNamespace = "opendatahub"

	conditionTypeReady                 = "Ready"
	conditionTypeProvisioningSucceeded = "ProvisioningSucceeded"
	conditionTypeDegraded              = "Degraded"
	conditionTypeGRPCGatewaySupported  = "GRPCGatewaySupported"

	// addressTypeHostname is the only address type the CR status publishes;
	// see the Addresses type in the API.
	addressTypeHostname = "hostname"

	annotationHTTP2Enable        = "ingress.operator.openshift.io/default-enable-http2"
	openshiftConfigGroup         = "config.openshift.io"
	gatewayAPIGroup              = "gateway.networking.k8s.io"
	gatewayKind                  = "Gateway"
	routeTerminationReencrypt    = "reencrypt"
	reasonRouteCertNotConfigured = "GatewayRouteCertificateNotConfigured"
	reasonRouteHTTP2Configured   = "GatewayRouteHTTP2Configured"
	reasonHTTP2Disabled          = "HTTP2Disabled"

	requeueWaitingForReady = 10 * time.Second
	requeueOnError         = 30 * time.Second
	requeueWhenReady       = 5 * time.Minute

	nameRestService            = "rest-service"
	nameRestServiceContainer   = "rest-server"
	nameFlightService          = "flight-service"
	nameFlightServiceContainer = "flight-server"
	nameDataConnectHub         = "data-connect-hub"
	nameDatabaseConfig         = "dch-database-config"
	nameSecretConfigTOML       = "secret-config.toml"
	nameKubeRbacProxy          = "kube-rbac-proxy"

	// OTLP exporter environment variables carrying spec.trace to the service containers.
	envOTLPEndpoint    = "OTEL_EXPORTER_OTLP_ENDPOINT"
	envOTLPInsecure    = "OTEL_EXPORTER_OTLP_INSECURE"
	envOTLPCertificate = "OTEL_EXPORTER_OTLP_CERTIFICATE"

	// Audit logging environment variables carrying spec.audit to the service containers.
	envAuditEnabled    = "AUDIT_ENABLED"
	envAuditLogQueries = "AUDIT_LOG_QUERIES"

	kindDeployment         = "Deployment"
	kindConfigMap          = "ConfigMap"
	kindService            = "Service"
	kindServiceAccount     = "ServiceAccount"
	kindSecret             = "Secret"
	kindNetworkPolicy      = "NetworkPolicy"
	kindHTTPRoute          = "HTTPRoute"
	kindClusterRole        = "ClusterRole"
	kindClusterRoleBinding = "ClusterRoleBinding"
	kindRole               = "Role"
	kindRoleBinding        = "RoleBinding"
	kindStatefulSet        = "StatefulSet"
	kindDaemonSet          = "DaemonSet"
	kindJob                = "Job"

	valueTrue  = "true"
	valueFalse = "false"

	repoURL = "https://github.com/opendatahub-io/data-connect-hub"

	platformConfigName = "opendatahub-dataconnecthub-config"

	finalizerName = "dataconnecthub.opendatahub.io/finalizer"

	labelManagedBy       = "dataconnecthub.opendatahub.io/managed-by"
	managedByDCHService  = "dataconnectservice"
	labelAppName         = "app.kubernetes.io/name"
	labelPartOf          = "app.kubernetes.io/part-of"
	annotationSpecHash   = "dataconnecthub/spec-hash"
	annotationConfigHash = "dataconnecthub/config-hash"

	releasePlatform = "platform"
)

// BuildVersion is set at build time via -ldflags.
var BuildVersion = "dev"

// DataConnectServiceReconciler reconciles a DataConnectService object
type DataConnectServiceReconciler struct {
	client.Client
	Scheme                   *runtime.Scheme
	ManifestsPath            string
	RestImage                string
	FlightImage              string
	KubeRbacProxyImage       string
	ControllerNamespace      string
	ControllerServiceAccount string
	FlightServiceClient      FlightServiceClient
	GlobalNamespaceConfig    GlobalNamespaceConfig

	// APIReader reads directly from the API server. The uninstall sweep
	// for tenant RoleBindings uses it: those bindings carry no owner
	// reference (the CR is namespaced and cannot own them), so a sweep
	// from the informer cache could miss one committed moments ago and
	// nothing else would delete it.
	APIReader client.Reader
}

type platformConfig struct {
	Distribution         dchv1alpha1.DistributionStatus
	PlatformVersion      string
	GatewayName          string
	GatewayNamespace     string
	RouteNamespace       string
	TokenReviewAudiences []string
}

// readPlatformConfig reads application defaults and runtime metadata from the
// ConfigMap in the application's namespace. Standalone users supply it directly;
// the planned Data-module integration delegates its management to the module
// operator. Explicit gateway and audience fields in the application spec win.
func (r *DataConnectServiceReconciler) readPlatformConfig(ctx context.Context, namespace string) platformConfig {
	cfg := platformConfig{
		Distribution: dchv1alpha1.DistributionStatus{
			Name:    "Standalone",
			Version: BuildVersion,
		},
		GatewayName:      defaultGatewayName,
		GatewayNamespace: defaultGatewayNamespace,
	}

	cm := &corev1.ConfigMap{}
	if err := r.Get(ctx, types.NamespacedName{Name: platformConfigName, Namespace: namespace}, cm); err != nil {
		if !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "failed to read platform ConfigMap, using defaults")
		}
		return cfg
	}

	if v := cm.Data["distribution.name"]; v != "" {
		cfg.Distribution.Name = v
	}
	if v := cm.Data["distribution.version"]; v != "" {
		cfg.Distribution.Version = v
	}
	cfg.PlatformVersion = cm.Data["platformVersion"]
	if v := cm.Data["gateway.name"]; v != "" {
		cfg.GatewayName = v
	}
	if v := cm.Data["gateway.namespace"]; v != "" {
		cfg.GatewayNamespace = v
	}
	cfg.RouteNamespace = cm.Data["gateway.routeNamespace"]
	if v := cm.Data["auth.tokenReviewAudiences"]; v != "" {
		var audiences []string
		for a := range strings.SplitSeq(v, ",") {
			if trimmed := strings.TrimSpace(a); trimmed != "" {
				audiences = append(audiences, trimmed)
			}
		}
		cfg.TokenReviewAudiences = audiences
	}

	return cfg
}

// +kubebuilder:rbac:groups=dataconnecthub.opendatahub.io,resources=dataconnectservices,verbs=get;list;watch;update
// +kubebuilder:rbac:groups=dataconnecthub.opendatahub.io,resources=dataconnectservices/status,verbs=update
// +kubebuilder:rbac:groups=dataconnecthub.opendatahub.io,resources=dataconnectservices/finalizers,verbs=update
// +kubebuilder:rbac:groups=dataconnecthub.opendatahub.io,resources=initdataconnectiontypes,verbs=create;delete
// DCH data plane resources are checked by SubjectAccessReview only. The
// controller needs the union of (1) the verbs kube-rbac-proxy checks for its
// own REST calls (create/list connection types, create connections, register
// flight services) and (2) every rule in the ClusterRoles it installs from
// config/base (dch-read, dch-read-write, dch-admin, rest-service-data-access),
// because RBAC escalation prevention requires holding a permission to grant it.
// Secret permissions are delegated only through named operand ClusterRoles and
// runtime namespace Roles, never held directly by this cluster-bound role.
// Keep these in sync with config/base/user-roles/clusterroles.yaml and the
// *-secret-access ClusterRoles under config/base.
// +kubebuilder:rbac:groups=dataconnecthub.opendatahub.io,resources=data-connections;data-connection-types,verbs=get;create;patch;delete
// +kubebuilder:rbac:groups=dataconnecthub.opendatahub.io,resources=data-store,verbs=get
// +kubebuilder:rbac:groups=dataconnecthub.opendatahub.io,resources=flight-services,verbs=create;delete
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;configmaps;serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,resourceNames=dch-rest-service-secret-access;dch-flight-service-secret-access,verbs=bind;escalate
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,resourceNames=dch-secret-export,verbs=escalate
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=referencegrants,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=gateways,verbs=get;list;watch
// +kubebuilder:rbac:groups=route.openshift.io,resources=routes,verbs=get
// +kubebuilder:rbac:groups=monitoring.coreos.com,resources=servicemonitors,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=config.openshift.io,resources=ingresses,verbs=get;list;watch
// +kubebuilder:rbac:groups=config.openshift.io,resources=apiservers,verbs=get;list;watch
// +kubebuilder:rbac:groups=operator.openshift.io,resources=ingresscontrollers,verbs=get;list;watch
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles;clusterrolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=authentication.k8s.io,resources=tokenreviews,verbs=create
// +kubebuilder:rbac:groups=authorization.k8s.io,resources=subjectaccessreviews,verbs=create

func (r *DataConnectServiceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if handled, err := r.reconcileApplicationDeletion(ctx, req); handled || err != nil {
		return ctrl.Result{}, err
	}
	if stop, result, err := r.reconcileCapability(ctx); stop || err != nil {
		return result, err
	}
	return r.reconcileApplication(ctx, req)
}

// Configuration errors or missing configuration must not strand a user who
// explicitly deletes an application. Establish shared-state ownership without
// reading platform configuration on this path.
func (r *DataConnectServiceReconciler) reconcileApplicationDeletion(ctx context.Context, req ctrl.Request) (bool, error) {
	var cr dchv1alpha1.DataConnectService
	if err := r.Get(ctx, req.NamespacedName, &cr); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if cr.DeletionTimestamp.IsZero() {
		return false, nil
	}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	var claim rbacv1.ClusterRole
	err := reader.Get(ctx, client.ObjectKey{Name: applicationClaimName}, &claim)
	selected := err == nil && claim.Annotations[applicationOwnerUID] == string(cr.UID)
	if err != nil && !apierrors.IsNotFound(err) {
		return true, err
	}
	if apierrors.IsNotFound(err) {
		var deployment appsv1.Deployment
		err := reader.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: "dch-" + nameRestService}, &deployment)
		if err == nil {
			selected = isOwnedBy(&deployment, cr.UID)
		} else if apierrors.IsNotFound(err) {
			var list dchv1alpha1.DataConnectServiceList
			if err := reader.List(ctx, &list); err != nil {
				return true, err
			}
			selected = len(list.Items) == 1
		} else {
			return true, err
		}
	}
	return true, r.finalizeApplication(ctx, &cr, selected)
}

// ensureApplicationClaim adds the finalizer and acquires the cluster-wide
// singleton claim. It returns done=true with the result to return when
// reconciliation must stop, either because the claim could not be persisted
// or another instance holds it.
func (r *DataConnectServiceReconciler) ensureApplicationClaim(
	ctx context.Context,
	req ctrl.Request,
	cr *dchv1alpha1.DataConnectService,
	platCfg *platformConfig,
) (ctrl.Result, bool, error) {
	if !controllerutil.ContainsFinalizer(cr, finalizerName) {
		controllerutil.AddFinalizer(cr, finalizerName)
		if err := r.Update(ctx, cr); err != nil {
			return ctrl.Result{}, true, err
		}
	}
	claimed, err := r.claimApplication(ctx, cr)
	if err != nil {
		return ctrl.Result{}, true, err
	}
	if !claimed {
		result, err := r.rejectApplication(ctx, req, platCfg, cr.Generation, "MultipleInstancesNotSupported",
			"Another DataConnectService holds the cluster singleton claim")
		return result, true, err
	}
	return ctrl.Result{}, false, nil
}

func (r *DataConnectServiceReconciler) reconcileApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var cr dchv1alpha1.DataConnectService
	if err := r.Get(ctx, req.NamespacedName, &cr); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	selection, err := selectDataConnectService(ctx, reader)
	if err != nil {
		if cr.DeletionTimestamp.IsZero() {
			cfg := r.readPlatformConfig(ctx, cr.Namespace)
			return r.rejectApplication(ctx, req, &cfg, cr.Generation, "ApplicationSelectionFailed", err.Error())
		}
		return ctrl.Result{}, err
	}
	selected := selection.Service != nil && selection.Service.UID == cr.UID

	// Handle deletion — run finalizer then allow GC
	if !cr.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.finalizeApplication(ctx, &cr, selected)
	}

	// Validate placement and singleton ownership before adding a finalizer or
	// touching application resources. Standalone installs have no platform
	// namespace constraint.
	platCfg := r.readPlatformConfig(ctx, cr.Namespace)
	if selection.Namespace != "" && cr.Namespace != selection.Namespace {
		return r.rejectApplication(ctx, req, &platCfg, cr.Generation, "UnsupportedNamespace",
			fmt.Sprintf("DataConnectService must be created in the platform-configured namespace %q", selection.Namespace))
	}
	if !selected {
		message := "Only one DataConnectService is supported per cluster"
		if selection.Service != nil {
			message += fmt.Sprintf("; active instance is %s/%s", selection.Service.Namespace, selection.Service.Name)
		}
		return r.rejectApplication(ctx, req, &platCfg, cr.Generation, "MultipleInstancesNotSupported", message)
	}

	// Ensure finalizer is present and this instance holds the singleton claim
	result, done, err := r.ensureApplicationClaim(ctx, req, &cr, &platCfg)
	if done {
		return result, err
	}

	log.Info("reconciling DataConnectService", "name", cr.Name, "namespace", cr.Namespace)

	// Bootstrap namespace-local read access before touching database/TLS Secrets.
	// Placement and singleton ownership have already been validated above.
	if err := r.ensureInfrastructureSecretAccess(ctx, cr.Namespace); err != nil {
		return ctrl.Result{}, err
	}
	// Phase 1: Validate database secret exists
	if err := r.validateDatabaseSecret(ctx, cr.Namespace); err != nil {
		log.Error(err, "database secret validation failed")
		return r.updateStatus(ctx, req, &platCfg, "Error", cr.Generation, func(cr *dchv1alpha1.DataConnectService) {
			r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, "DatabaseSecretMissing", err.Error())
			r.setCondition(cr, conditionTypeReady, metav1.ConditionFalse, "DatabaseSecretMissing", err.Error())
			r.setCondition(cr, conditionTypeProvisioningSucceeded, metav1.ConditionFalse, "DatabaseSecretMissing",
				"Secret 'dch-database-config' with key secret-config.toml is required")
		})
	}

	// Resolve the global namespaces for status.globalTenants. Error paths
	// below keep the last recorded value; every later status update records
	// them.
	globalNamespaces, err := labeledGlobalNamespaces(ctx, r, r.GlobalNamespaceConfig)
	if err != nil {
		log.Error(err, "failed to resolve global namespaces")
		return r.updateStatus(ctx, req, &platCfg, "Error", cr.Generation, func(cr *dchv1alpha1.DataConnectService) {
			r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, "GlobalNamespaceError", err.Error())
			r.setCondition(cr, conditionTypeReady, metav1.ConditionFalse, "GlobalNamespaceError", err.Error())
			r.setCondition(cr, conditionTypeProvisioningSucceeded, metav1.ConditionFalse, "GlobalNamespaceError", "Failed to resolve global namespaces")
		})
	}

	// Phase 2: Render and apply all manifests (services + gateway)
	if err := r.reconcileManifests(ctx, &cr, &platCfg); err != nil {
		if meta.IsNoMatchError(err) {
			log.Info("Gateway API CRDs not installed, skipping HTTPRoute creation")
		} else {
			log.Error(err, "failed to reconcile manifests")
			return r.updateStatus(ctx, req, &platCfg, "Error", cr.Generation, func(cr *dchv1alpha1.DataConnectService) {
				r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, "ManifestError", err.Error())
				r.setCondition(cr, conditionTypeReady, metav1.ConditionFalse, "ManifestError", err.Error())
				r.setCondition(cr, conditionTypeProvisioningSucceeded, metav1.ConditionFalse, "ManifestError", "Failed to apply manifests")
			})
		}
	}

	// Phase 2b: Render and apply custom connector deployments and assess
	// their readiness. A failure here degrades only the custom connector
	// path: the built-in services below must still reconcile, register, and
	// report Ready.
	customState := r.assessCustomConnectors(ctx, &cr, &platCfg)

	// Phase 3: Ensure InitDataConnectionType CRs exist in the DCS namespace.
	// Built-in types are independent of the custom connector path; custom
	// types are only ensured for a spec that passed custom reconciliation.
	r.ensureInitDataConnectionTypes(ctx, &cr)
	if customState.reconcileErr == nil {
		r.ensureCustomConnectorIDCTs(ctx, &cr)
	}

	// Phase 4: Check the built-in deployments are ready before registering
	// flight services. Custom connector deployments do not gate this: a broken
	// custom connector must not block built-in registration.
	pendingDeployments, failedDeployments, err := r.pendingBuiltinDeployments(ctx, &cr)
	if err != nil {
		log.Error(err, "failed to check deployment readiness")
		return r.updateStatus(ctx, req, &platCfg, "Error", cr.Generation, func(cr *dchv1alpha1.DataConnectService) {
			r.setGlobalTenants(cr, globalNamespaces)
			r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, "DeploymentCheckError", err.Error())
			r.setCondition(cr, conditionTypeReady, metav1.ConditionFalse, "DeploymentCheckError", err.Error())
			r.setCondition(cr, conditionTypeProvisioningSucceeded, metav1.ConditionTrue, "ProvisioningComplete", "Manifests applied successfully")
		})
	}
	if len(pendingDeployments) > 0 {
		msg := fmt.Sprintf("Waiting for deployments: %v", pendingDeployments)
		log.Info(msg)
		var gatewayErr error
		phase := "Progressing"
		degraded := deploymentsDegraded(&cr, failedDeployments)
		if degraded {
			phase = "Error"
		}
		result, err := r.updateStatus(ctx, req, &platCfg, phase, cr.Generation, func(cr *dchv1alpha1.DataConnectService) {
			r.setGlobalTenants(cr, globalNamespaces)
			gatewayErr = r.gatewayStatus(ctx, cr, &platCfg)
			r.setCondition(cr, conditionTypeReady, metav1.ConditionFalse, "WaitingForDeployments", msg)
			r.setCondition(cr, conditionTypeProvisioningSucceeded, metav1.ConditionTrue, "ProvisioningComplete", "Manifests applied successfully")
			if degraded {
				r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, "DeploymentsUnavailable", msg)
			} else {
				r.setCondition(cr, conditionTypeDegraded, metav1.ConditionFalse, "WaitingForDeployments", "Deployments are starting")
				r.setCustomConnectorDegradedCondition(cr, customState, false)
			}
			r.checkGRPCGatewaySupport(ctx, cr, &platCfg)
		})
		if err != nil {
			return result, err
		}
		if gatewayErr != nil {
			log.Error(gatewayErr, "failed to resolve the gateway address, keeping the last-known value")
			return ctrl.Result{RequeueAfter: requeueOnError}, nil
		}
		return result, nil
	}

	// Phase 5: Register the built-in flight service as soon as the built-in
	// deployments are ready, regardless of custom connector health, so OOB
	// connector discovery and connection-type audit are never blocked.
	if err := r.registerFlightService(ctx, &cr); err != nil {
		log.Error(err, "failed to register flight service")
		return r.updateStatus(ctx, req, &platCfg, "Error", cr.Generation, func(cr *dchv1alpha1.DataConnectService) {
			r.setGlobalTenants(cr, globalNamespaces)
			r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, "FlightRegistrationError", err.Error())
			r.setCondition(cr, conditionTypeReady, metav1.ConditionFalse, "FlightRegistrationError", err.Error())
			r.setCondition(cr, conditionTypeProvisioningSucceeded, metav1.ConditionTrue, "ProvisioningComplete", "Manifests applied successfully")
		})
	}
	// Phase 5b: Register each custom connector whose own deployment is ready.
	// Reconciliation errors are not per-entry: they skip registration for
	// every entry until the spec applies cleanly again. Registration
	// failures are per-entry and aggregated: they degrade the instance
	// without blocking built-in readiness or the remaining ready entries,
	// and the periodic requeue retries the failing entries.
	if customState.reconcileErr == nil {
		if err := r.registerCustomFlightServices(ctx, &cr, customState.ready); err != nil {
			customState.registrationErr = err
			log.Error(err, "Custom connector: failed to register flight services")
		}
	}

	// All built-in deployments are ready; custom connector failures degrade
	// the instance without blocking built-in readiness.
	var gatewayErr error
	result, err = r.updateStatus(ctx, req, &platCfg, "Ready", cr.Generation, func(cr *dchv1alpha1.DataConnectService) {
		r.setGlobalTenants(cr, globalNamespaces)
		gatewayErr = r.gatewayStatus(ctx, cr, &platCfg)
		r.setCondition(cr, conditionTypeReady, metav1.ConditionTrue, "Ready", "All resources reconciled and ready")
		r.setCondition(cr, conditionTypeProvisioningSucceeded, metav1.ConditionTrue, "ProvisioningComplete", "Manifests applied successfully")
		r.setCondition(cr, conditionTypeDegraded, metav1.ConditionFalse, "Reconciled", "No errors")
		r.setCustomConnectorDegradedCondition(cr, customState, true)
		r.checkGRPCGatewaySupport(ctx, cr, &platCfg)
	})
	if err != nil {
		return result, err
	}
	if gatewayErr != nil {
		log.Error(gatewayErr, "failed to resolve the gateway address, keeping the last-known value")
		return ctrl.Result{RequeueAfter: requeueOnError}, nil
	}
	return result, nil
}

// deploymentsDegraded reports whether the built-in deployments themselves are
// degraded: a deployment reported a terminal failure, built-in health was lost
// after the instance was Ready, or a built-in outage is still in progress. The
// DeploymentsUnavailable reason keeps degradation sticky across passes while
// built-in deployments remain pending, even without a terminal failure
// condition; custom-owned Degraded reasons do not count, so a broken custom
// connector cannot flip a merely progressing built-in rollout into an error
// phase.
func deploymentsDegraded(cr *dchv1alpha1.DataConnectService, failed []string) bool {
	if len(failed) > 0 {
		return true
	}
	if meta.IsStatusConditionTrue(cr.Status.Conditions, conditionTypeReady) {
		return true
	}
	cond := meta.FindStatusCondition(cr.Status.Conditions, conditionTypeDegraded)
	return cond != nil &&
		cond.Status == metav1.ConditionTrue &&
		cond.Reason == "DeploymentsUnavailable"
}

func (r *DataConnectServiceReconciler) finalizeApplication(ctx context.Context, cr *dchv1alpha1.DataConnectService, selected bool) error {
	// Drain namespace imports before clearing annotations or revoking their
	// grants, just as capability removal does. This path also handles a user
	// deleting the application while the platform capability remains Managed.
	capabilityCleanupFence.Lock()
	defer capabilityCleanupFence.Unlock()
	if !controllerutil.ContainsFinalizer(cr, finalizerName) {
		return nil
	}
	logf.FromContext(ctx).Info("Running finalizer for DataConnectService")
	if err := r.deleteGatewayRoutes(ctx, cr, ""); err != nil {
		return err
	}
	// Rejected CRs from older controller versions may still carry a
	// finalizer. They must not sweep the active instance's shared state.
	if selected {
		if err := r.clearSyncedAnnotations(ctx); err != nil {
			return err
		}
		if err := r.deleteInitDataConnectionTypes(ctx, cr.Namespace); err != nil {
			return err
		}
	}
	if err := r.deleteClusterScopedResources(ctx, cr.UID); err != nil {
		return err
	}
	if selected {
		if err := r.deleteTenantRoleBindings(ctx); err != nil {
			return err
		}
		if err := r.deleteControllerSecretAccess(ctx, migrationRoleName); err != nil {
			return err
		}
		if err := r.deleteControllerSecretAccess(ctx, infrastructureRoleName); err != nil {
			return err
		}
	}
	if err := r.releaseApplicationClaim(ctx, cr); err != nil {
		return err
	}
	controllerutil.RemoveFinalizer(cr, finalizerName)
	return r.Update(ctx, cr)
}

func (r *DataConnectServiceReconciler) rejectApplication(
	ctx context.Context, req ctrl.Request, cfg *platformConfig, observedGeneration int64, reason, message string,
) (ctrl.Result, error) {
	return r.updateStatus(ctx, req, cfg, "Error", observedGeneration, func(cr *dchv1alpha1.DataConnectService) {
		r.setCondition(cr, conditionTypeReady, metav1.ConditionFalse, reason, message)
		r.setCondition(cr, conditionTypeProvisioningSucceeded, metav1.ConditionFalse, reason, message)
		r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, reason, message)
	})
}

// updateStatus writes the status built from the reconcile of the generation
// passed as observedGeneration. The object is re-read for the write, and that
// read may already carry a newer generation than the snapshot the reconcile
// materialized; observedGeneration must never claim a spec the deployed
// resources were not reconciled from, so the in-memory copy is pinned to the
// reconciled generation for the status and its conditions. The stored
// metadata is not affected by a status subresource update.
func (r *DataConnectServiceReconciler) updateStatus(
	ctx context.Context,
	req ctrl.Request,
	platCfg *platformConfig,
	phase string,
	observedGeneration int64,
	mutate func(*dchv1alpha1.DataConnectService),
) (ctrl.Result, error) {
	var cr dchv1alpha1.DataConnectService
	if err := r.Get(ctx, req.NamespacedName, &cr); err != nil {
		return ctrl.Result{}, err
	}

	cr.Generation = observedGeneration

	cr.Status.Phase = phase
	cr.Status.ObservedGeneration = observedGeneration
	cr.Status.Distribution = platCfg.Distribution
	mutate(&cr)
	// Final checks (for example gateway HTTP/2 support) can override Ready.
	// Acknowledge an upgrade only after those checks, preserving the previous
	// platform release while the application is not ready.
	ready := meta.IsStatusConditionTrue(cr.Status.Conditions, conditionTypeReady)
	cr.Status.Releases = r.buildReleases(&cr, platCfg, ready)

	if err := r.Status().Update(ctx, &cr); err != nil {
		return ctrl.Result{}, err
	}

	if ready {
		return ctrl.Result{RequeueAfter: requeueWhenReady}, nil
	}
	if phase == "Error" {
		return ctrl.Result{RequeueAfter: requeueOnError}, nil
	}
	return ctrl.Result{RequeueAfter: requeueWaitingForReady}, nil
}

// buildReleases constructs the status.releases list.
// The platform version entry is only advanced when the module is Ready,
// implementing the v2 platform version handshake protocol.
func (r *DataConnectServiceReconciler) buildReleases(
	cr *dchv1alpha1.DataConnectService,
	platCfg *platformConfig,
	isReady bool,
) []dchv1alpha1.ReleaseStatus {
	releases := make([]dchv1alpha1.ReleaseStatus, 2, 3)
	releases[0] = dchv1alpha1.ReleaseStatus{Name: "rest-service", RepoUrl: repoURL, Version: BuildVersion}
	releases[1] = dchv1alpha1.ReleaseStatus{Name: "flight-service", RepoUrl: repoURL, Version: BuildVersion}

	if platCfg.PlatformVersion == "" {
		return releases
	}

	platformRelease := dchv1alpha1.ReleaseStatus{
		Name: releasePlatform,
	}

	if isReady {
		platformRelease.Version = platCfg.PlatformVersion
	} else {
		for _, r := range cr.Status.Releases {
			if r.Name == releasePlatform {
				platformRelease.Version = r.Version
				break
			}
		}
	}

	return append(releases, platformRelease)
}

// reconcileManifests renders and applies the service manifests.
func (r *DataConnectServiceReconciler) reconcileManifests(
	ctx context.Context,
	cr *dchv1alpha1.DataConnectService,
	platCfg *platformConfig,
) error {
	if err := validateRestServiceConnectorSettings(cr.Spec.RestService); err != nil {
		return err
	}
	manifestPath := filepath.Join(r.ManifestsPath, "base")
	if r.openShiftMonitoringAvailable(ctx) {
		manifestPath = filepath.Join(r.ManifestsPath, "overlays", "openshift")
	}

	gw := r.resolveGateway(cr, platCfg)
	restPatches := buildServicePatches(nameRestService, nameRestServiceContainer, cr.Spec.RestService)
	var flightPatches []kustypes.Patch
	if cr.Spec.FlightService != nil {
		flightPatches = buildServicePatches(nameFlightService, nameFlightServiceContainer, &cr.Spec.FlightService.ServiceOverrides)
	}
	gwPatches, err := buildGatewayPatches(&gw)
	if err != nil {
		return err
	}

	patches := make([]kustypes.Patch, 0, len(restPatches)+len(flightPatches)+len(gwPatches))
	patches = append(patches, restPatches...)
	patches = append(patches, flightPatches...)
	patches = append(patches, gwPatches...)

	paramsEnvOverrides := map[string]string{
		RelatedImageRestService:   r.RestImage,
		RelatedImageFlightService: r.FlightImage,
		RelatedImageKubeRbacProxy: r.KubeRbacProxyImage,
		paramsGatewayName:         gw.Name,
		paramsGatewayNamespace:    gw.Namespace,
		paramsOperandNamespace:    cr.Namespace,
	}
	if r.ControllerNamespace != "" {
		paramsEnvOverrides[paramsControllerNamespace] = r.ControllerNamespace
	}
	resources, err := renderKustomization(r.ManifestsPath, manifestPath, patches, paramsEnvOverrides)
	if err != nil {
		return fmt.Errorf("rendering manifests: %w", err)
	}

	resources = renderFlightService(resources, cr.Name)
	flightInstanceName := flightServiceResourceName(cr.Name)

	tlsProfile, err := platformtls.LoadWithAdherence(ctx, r.Client)
	if err != nil {
		logf.FromContext(ctx).Error(err, "failed to resolve cluster TLS profile for kube-rbac-proxy")
		return fmt.Errorf("resolving cluster TLS profile for kube-rbac-proxy: %w", err)
	}
	if err := setKubeRbacProxyTLSOpts(ctx, resources, tlsProfile.Spec); err != nil {
		return fmt.Errorf("projecting TLS profile to kube-rbac-proxy: %w", err)
	}

	// Only the DataConnectService namespace, which holds the built-in
	// connection types, is a global connection type tenant. Global
	// namespaces are left out on purpose; see GlobalNamespaceLabel.
	if err := setConfigMapGlobalTenants(resources, []string{cr.Namespace}); err != nil {
		return fmt.Errorf("setting config namespace: %w", err)
	}
	if err := setConfigMapDiscoveryServiceAccount(resources, cr.Namespace, flightInstanceName); err != nil {
		return fmt.Errorf("setting discovery service account: %w", err)
	}
	if err := setConfigMapFlightServiceAddress(resources, cr.Namespace, flightInstanceName); err != nil {
		return fmt.Errorf("setting flight service address: %w", err)
	}
	if err := setConfigMapFlightTLSProfile(ctx, resources, flightInstanceName, tlsProfile.Spec); err != nil {
		return fmt.Errorf("setting flight TLS profile: %w", err)
	}
	if cr.Spec.FlightService != nil {
		if err := setConfigMapFlightConnectorSettings(resources, flightInstanceName, &cr.Spec.FlightService.ServiceOverrides); err != nil {
			return fmt.Errorf("setting flight-service connector configuration: %w", err)
		}
	}

	if !reconcileTraceEnv(resources, cr.Spec.Trace, nameRestServiceContainer, nameFlightServiceContainer) {
		logf.FromContext(ctx).V(1).Info("trace reconciliation: no service container found in rendered manifests")
	}

	if !reconcileAuditEnv(resources, cr.Spec.Audit, nameRestServiceContainer, nameFlightServiceContainer) {
		logf.FromContext(ctx).V(1).Info("audit reconciliation: no service container found in rendered manifests")
	}

	audiences := r.resolveTokenReviewAudiences(cr, platCfg)
	if len(audiences) > 0 {
		updated, err := setConfigMapAudiences(resources, audiences)
		if err != nil {
			return fmt.Errorf("setting token review audiences: %w", err)
		}
		if !updated {
			logf.FromContext(ctx).Info("tokenReviewAudiences specified but no config.toml with [auth] section found in rendered manifests")
		}
		setKubeRbacProxyAudiences(resources, audiences)
	}

	if err := r.annotateDeploymentsWithContentHash(ctx, resources, cr.Namespace); err != nil {
		return fmt.Errorf("annotating deployments with content hash: %w", err)
	}

	// Deploy operands before Gateway resources so missing Gateway API CRDs
	// cannot prevent an otherwise usable in-cluster installation.
	var routes, operands []*unstructured.Unstructured
	for _, obj := range resources {
		if obj.GetKind() == kindHTTPRoute {
			routes = append(routes, obj)
		} else {
			operands = append(operands, obj)
		}
	}
	if err := r.applyResources(ctx, cr, cr.Namespace, operands); err != nil {
		return err
	}
	routes, err = r.reconcileGatewayRouting(ctx, cr, gw, routes)
	if err != nil {
		return err
	}
	if err := r.applyResources(ctx, cr, cr.Namespace, routes); err != nil {
		return err
	}
	routeNamespace := gw.RouteNamespace
	if routeNamespace == "" {
		routeNamespace = cr.Namespace
	}
	return r.deleteGatewayRoutes(ctx, cr, routeNamespace)
}

func (r *DataConnectServiceReconciler) registerFlightService(ctx context.Context, cr *dchv1alpha1.DataConnectService) error {
	if r.FlightServiceClient == nil {
		return nil
	}
	log := logf.FromContext(ctx)
	flightName := flightServiceResourceName(cr.Name)
	flightFQDN := fmt.Sprintf("dch-%s.%s.svc", flightName, cr.Namespace)
	internalURL := fmt.Sprintf("https://%s:8443", flightFQDN)

	fs := FlightServiceRegistration{
		Name:        flightName,
		Namespace:   cr.Namespace,
		ExternalURL: internalURL,
		InternalURL: internalURL,
		Status:      FlightServiceStatus{Ready: true},
	}

	if err := r.FlightServiceClient.RegisterFlightService(ctx, cr.Namespace, fs); err != nil {
		if errors.Is(err, ErrConflict) {
			log.V(1).Info("flight service already registered", "name", flightName)
			return nil
		}
		if errors.Is(err, ErrServiceUnavailable) {
			log.Info("REST service unavailable for flight registration, requeuing", "name", flightName)
			return err
		}
		return fmt.Errorf("registering flight service %s: %w", flightName, err)
	}
	log.Info("registered flight service", "name", flightName)
	return nil
}

// openShiftMonitoringAvailable reports whether this is an OpenShift cluster on
// which the prometheus-operator ServiceMonitor API is served, i.e. whether the
// overlays/openshift manifests can be applied. Detection goes through discovery
// rather than the platform ConfigMap because Distribution defaults to
// "Standalone" when that ConfigMap is absent, which would silently drop metrics.
func (r *DataConnectServiceReconciler) openShiftMonitoringAvailable(ctx context.Context) bool {
	return r.kindServed(ctx, openshiftConfigGroup, "v1", "ClusterVersion") &&
		r.kindServed(ctx, "monitoring.coreos.com", "v1", "ServiceMonitor")
}

// kindServed reports whether the cluster serves the given group/version/kind.
// The version is pinned rather than left to discovery so that the check matches
// the apiVersion of the manifests that will be applied. The RESTMapper reloads
// discovery for the group on a miss, so a CRD installed after start-up is picked
// up on a later reconcile.
func (r *DataConnectServiceReconciler) kindServed(ctx context.Context, group, version, kind string) bool {
	_, err := r.RESTMapper().RESTMapping(schema.GroupKind{Group: group, Kind: kind}, version)
	if err == nil {
		return true
	}
	if !meta.IsNoMatchError(err) {
		logf.FromContext(ctx).Error(err, "checking API availability", "group", group, "version", version, "kind", kind)
	}
	return false
}

// ensureInitDataConnectionTypes reads connection type definitions from the
// manifests directory and creates corresponding IDCT CRs in the DCS CR
// namespace so they register under the correct (global) tenant.
func (r *DataConnectServiceReconciler) ensureInitDataConnectionTypes(ctx context.Context, cr *dchv1alpha1.DataConnectService) {
	log := logf.FromContext(ctx)

	typesDir := filepath.Join(r.ManifestsPath, "connection-types")
	entries, err := os.ReadDir(typesDir)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		log.Error(err, "failed to read connection-types directory")
		return
	}

	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".yaml" {
			continue
		}

		data, err := os.ReadFile(filepath.Join(typesDir, entry.Name())) //nolint:gosec // reads controller-bundled connection-type manifests
		if err != nil {
			log.Error(err, "failed to read connection type file", "file", entry.Name())
			continue
		}

		var spec connectionTypeFile
		if err := yaml.Unmarshal(data, &spec); err != nil {
			log.Error(err, "failed to parse connection type file", "file", entry.Name())
			continue
		}

		name := strings.TrimSuffix(entry.Name(), ".yaml")
		existing := &dchv1alpha1.InitDataConnectionType{}
		key := types.NamespacedName{Name: name, Namespace: cr.Namespace}
		if err := r.Get(ctx, key, existing); err == nil {
			continue
		}

		idct := &dchv1alpha1.InitDataConnectionType{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: cr.Namespace,
			},
			Spec: spec.toIDCTSpec(),
		}
		// The owner reference lets GC remove the IDCTs with the CR even if
		// the finalizer's explicit cleanup is skipped.
		if err := controllerutil.SetControllerReference(cr, idct, r.Scheme); err != nil {
			log.Error(err, "failed to set owner reference on InitDataConnectionType", "name", name)
			continue
		}
		if err := r.Create(ctx, idct); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				log.Error(err, "failed to create InitDataConnectionType", "name", name)
			}
		} else {
			log.Info("created InitDataConnectionType", "name", name, "namespace", cr.Namespace)
		}
	}
}

type connectionTypeFile struct {
	Name              string                   `json:"name"`
	Label             string                   `json:"label"`
	Provider          string                   `json:"provider"`
	Description       string                   `json:"description"`
	CredentialsFields []connectionTypeFieldDef `json:"credentials_fields"`
	Tags              []string                 `json:"tags"`
}

type connectionTypeFieldDef struct {
	Name         string                  `json:"name"`
	Label        string                  `json:"label"`
	Description  string                  `json:"description"`
	Required     bool                    `json:"required"`
	Type         string                  `json:"type"`
	DefaultValue string                  `json:"default_value"`
	Sensitive    bool                    `json:"sensitive"`
	EnumValues   []dchv1alpha1.EnumValue `json:"enum_values"`
	Multiple     bool                    `json:"multiple"`
}

func (f *connectionTypeFile) toIDCTSpec() dchv1alpha1.InitDataConnectionTypeSpec {
	fields := make([]dchv1alpha1.CredentialsField, len(f.CredentialsFields))
	for i, cf := range f.CredentialsFields {
		fields[i] = dchv1alpha1.CredentialsField{
			Name:       cf.Name,
			Label:      cf.Label,
			Required:   cf.Required,
			Type:       cf.Type,
			Sensitive:  cf.Sensitive,
			EnumValues: cf.EnumValues,
			Multiple:   cf.Multiple,
		}
		if cf.Description != "" {
			fields[i].Description = &cf.Description
		}
		if cf.DefaultValue != "" {
			fields[i].DefaultValue = &cf.DefaultValue
		}
	}
	spec := dchv1alpha1.InitDataConnectionTypeSpec{
		Name:              f.Name,
		Provider:          f.Provider,
		CredentialsFields: fields,
		Tags:              f.Tags,
	}
	if f.Label != "" {
		spec.Label = &f.Label
	}
	if f.Description != "" {
		spec.Description = &f.Description
	}
	return spec
}

// deleteInitDataConnectionTypes removes IDCT CRs from the DCS namespace so
// they get re-created on a future install with a fresh database.
func (r *DataConnectServiceReconciler) deleteInitDataConnectionTypes(ctx context.Context, namespace string) error {
	var list dchv1alpha1.InitDataConnectionTypeList
	if err := r.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing InitDataConnectionTypes for cleanup in namespace %s: %w", namespace, err)
	}
	for i := range list.Items {
		idct := &list.Items[i]
		if err := r.Delete(ctx, idct); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("deleting InitDataConnectionType %s/%s: %w", idct.Namespace, idct.Name, err)
		}
	}

	var remaining dchv1alpha1.InitDataConnectionTypeList
	if err := r.List(ctx, &remaining, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("verifying InitDataConnectionType cleanup in namespace %s: %w", namespace, err)
	}
	if len(remaining.Items) != 0 {
		return fmt.Errorf("waiting for %d InitDataConnectionType resource(s) to be deleted from namespace %s", len(remaining.Items), namespace)
	}
	return nil
}

// clearSyncedAnnotations removes the dataconnecthub synced annotation from
// connection-type ConfigMaps and connection Secrets so they get re-promoted
// on a future install.
func (r *DataConnectServiceReconciler) clearSyncedAnnotations(ctx context.Context) error {
	log := logf.FromContext(ctx)
	var cleanupErr error

	var cmList corev1.ConfigMapList
	if err := r.List(ctx, &cmList, client.HasLabels{labelODHConnectionType}); err != nil {
		log.Error(err, "failed to list connection-type ConfigMaps for cleanup")
		cleanupErr = errors.Join(cleanupErr, err)
	} else {
		for i := range cmList.Items {
			cm := &cmList.Items[i]
			if cm.Annotations[annotationDCHSynced] == valueSyncedTrue {
				patch := client.MergeFrom(cm.DeepCopy())
				delete(cm.Annotations, annotationDCHSynced)
				if err := r.Patch(ctx, cm, patch); err != nil {
					log.Error(err, "failed to clear synced annotation", "configmap", cm.Name, "namespace", cm.Namespace)
					cleanupErr = errors.Join(cleanupErr, err)
				}
			}
		}
	}

	// Bindings are revoked only after cleanup. A Role still terminating after
	// its binding was removed must not trigger an unauthorized Secret rescan.
	namespaces, err := managedSecretAccessNamespaces(ctx, r.directReader(), migrationRoleName)
	if err != nil {
		return errors.Join(cleanupErr, err)
	}
	for namespace := range namespaces {
		// Repair only an already-recorded cleanup grant if its Role drifted or
		// disappeared. Never discover or opt in a new namespace during removal.
		if r.ControllerNamespace != "" && r.ControllerServiceAccount != "" {
			if err := r.secretAccess().ensure(ctx, namespace, migrationRoleName, migrationSecretVerbs()); err != nil {
				cleanupErr = errors.Join(cleanupErr, err)
				continue
			}
		}
		if err := r.clearTenantSecretAnnotations(ctx, namespace); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
		}
	}
	return cleanupErr
}

func (r *DataConnectServiceReconciler) clearTenantSecretAnnotations(ctx context.Context, namespace string) error {
	for cursor := ""; ; {
		var secrets corev1.SecretList
		if err := r.directReader().List(ctx, &secrets, client.InNamespace(namespace), client.MatchingLabels{labelODHDashboard: valueTrue}, client.Limit(100), client.Continue(cursor)); err != nil {
			return err
		}
		for i := range secrets.Items {
			secret := &secrets.Items[i]
			if secret.Annotations[annotationDCHSynced] != valueSyncedTrue {
				continue
			}
			patch := client.MergeFromWithOptions(secret.DeepCopy(), client.MergeFromWithOptimisticLock{})
			delete(secret.Annotations, annotationDCHSynced)
			if err := r.Patch(ctx, secret, patch); client.IgnoreNotFound(err) != nil {
				return err
			}
		}
		cursor = secrets.Continue
		if cursor == "" {
			return nil
		}
	}
}

func (r *DataConnectServiceReconciler) deleteClusterScopedResources(ctx context.Context, ownerUID types.UID) error {
	log := logf.FromContext(ctx)
	var cleanupErr error

	var clusterRoles rbacv1.ClusterRoleList
	if err := r.List(ctx, &clusterRoles, client.MatchingLabels{labelManagedBy: managedByDCHService}); err != nil {
		return fmt.Errorf("listing DCH ClusterRoles for cleanup: %w", err)
	} else {
		for i := range clusterRoles.Items {
			role := &clusterRoles.Items[i]
			if isOwnedBy(role, ownerUID) {
				if err := r.Delete(ctx, role); err != nil && !apierrors.IsNotFound(err) {
					log.Error(err, "Failed to delete DCH ClusterRole", "name", role.Name)
					cleanupErr = errors.Join(cleanupErr, fmt.Errorf("deleting ClusterRole %s: %w", role.Name, err))
				}
			}
		}
	}

	var clusterRoleBindings rbacv1.ClusterRoleBindingList
	if err := r.List(ctx, &clusterRoleBindings, client.MatchingLabels{labelManagedBy: managedByDCHService}); err != nil {
		return fmt.Errorf("listing DCH ClusterRoleBindings for cleanup: %w", err)
	} else {
		for i := range clusterRoleBindings.Items {
			binding := &clusterRoleBindings.Items[i]
			if isOwnedBy(binding, ownerUID) {
				if err := r.Delete(ctx, binding); err != nil && !apierrors.IsNotFound(err) {
					log.Error(err, "Failed to delete DCH ClusterRoleBinding", "name", binding.Name)
					cleanupErr = errors.Join(cleanupErr, fmt.Errorf("deleting ClusterRoleBinding %s: %w", binding.Name, err))
				}
			}
		}
	}
	return cleanupErr
}

// resolveGateway merges gateway config: CR spec overrides ConfigMap, which overrides hardcoded defaults.
func (r *DataConnectServiceReconciler) resolveGateway(cr *dchv1alpha1.DataConnectService, platCfg *platformConfig) dchv1alpha1.Gateway {
	gw := dchv1alpha1.Gateway{
		Name:           platCfg.GatewayName,
		Namespace:      platCfg.GatewayNamespace,
		RouteNamespace: platCfg.RouteNamespace,
	}
	if cr.Spec.Gateway != nil {
		gw.Name = cr.Spec.Gateway.Name
		gw.Namespace = cr.Spec.Gateway.Namespace
		if cr.Spec.Gateway.RouteNamespace != "" {
			gw.RouteNamespace = cr.Spec.Gateway.RouteNamespace
		}
	}
	return gw
}

func (r *DataConnectServiceReconciler) resolveTokenReviewAudiences(cr *dchv1alpha1.DataConnectService, platCfg *platformConfig) []string {
	if cr.Spec.TokenReviewAudiences != nil {
		return cr.Spec.TokenReviewAudiences
	}
	return platCfg.TokenReviewAudiences
}

// gatewayStatus records the gateway attachment and the client-usable address
// in the CR status. When no hostname resolves, Addresses is cleared rather
// than carrying an empty value -- an entry that looks like an address but
// cannot be connected to is the trap this field exists to avoid. A transient
// lookup failure is returned without touching Addresses, so the CR keeps its
// last-known value and the caller can retry.
func (r *DataConnectServiceReconciler) gatewayStatus(ctx context.Context, cr *dchv1alpha1.DataConnectService, platCfg *platformConfig) error {
	gw := r.resolveGateway(cr, platCfg)
	cr.Status.HttpRoute = httpRouteResourceName(cr.Name)
	cr.Status.Gateway = &dchv1alpha1.Gateway{
		Name:           gw.Name,
		Namespace:      gw.Namespace,
		RouteNamespace: gw.RouteNamespace,
	}
	hostname, err := r.resolveGatewayHostname(ctx, gw.Namespace, gw.Name)
	if err != nil {
		return err
	}
	if hostname != "" {
		cr.Status.Addresses = []dchv1alpha1.Addresses{
			{
				Type:  addressTypeHostname,
				Value: hostname,
			},
		}
	} else {
		cr.Status.Addresses = nil
	}
	return nil
}

// checkGRPCGatewaySupport checks the two Route prerequisites for gRPC ALPN:
// HTTP/2 enabled on ingress and an explicit Route certificate/key. Inheriting
// the ingress certificate is not sufficient, even if HTTP/2 is enabled. An
// explicitly attached wildcard certificate is allowed. This does not probe ALPN.
func (r *DataConnectServiceReconciler) checkGRPCGatewaySupport(ctx context.Context, cr *dchv1alpha1.DataConnectService, platCfg *platformConfig) {
	enabled, known := r.http2Enabled(ctx)
	if !known {
		r.setCondition(cr, conditionTypeGRPCGatewaySupported, metav1.ConditionUnknown, "IngressHTTP2Unknown",
			"Cannot determine whether cluster ingress has HTTP/2 enabled")
		return
	}
	if !enabled {
		message := "gRPC (flight-service) through the gateway Route requires HTTP/2. Enable " +
			annotationHTTP2Enable + "=true on the cluster ingress or serving IngressController."
		r.unsupportedGRPCGateway(cr, reasonHTTP2Disabled, "GatewayHTTP2Disabled", message)
		return
	}

	gw := r.resolveGateway(cr, platCfg)
	route, err := r.getGatewayRoute(ctx, gw.Namespace, gw.Name)
	if err != nil {
		r.setCondition(cr, conditionTypeGRPCGatewaySupported, metav1.ConditionUnknown, "GatewayRouteUnavailable",
			fmt.Sprintf("Cannot inspect gateway Route %s/%s: %v", gw.Namespace, gw.Name, err))
		return
	}
	termination, _, _ := unstructured.NestedString(route.Object, "spec", "tls", "termination")
	if termination != "edge" && termination != routeTerminationReencrypt {
		r.setCondition(cr, conditionTypeGRPCGatewaySupported, metav1.ConditionUnknown, "GatewayRouteNotTLSTerminated",
			"Gateway Route is not edge- or reencrypt-terminated; Route certificate check does not apply")
		return
	}
	certificate, _, _ := unstructured.NestedString(route.Object, "spec", "tls", "certificate")
	key, _, _ := unstructured.NestedString(route.Object, "spec", "tls", "key")
	if strings.TrimSpace(certificate) == "" || strings.TrimSpace(key) == "" {
		message := fmt.Sprintf("Gateway Route %s/%s must have both spec.tls.certificate and spec.tls.key explicitly configured instead of relying on the default ingress certificate for HTTP/2 ALPN", gw.Namespace, gw.Name)
		r.unsupportedGRPCGateway(cr, reasonRouteCertNotConfigured, reasonRouteCertNotConfigured, message)
		return
	}
	r.setCondition(cr, conditionTypeGRPCGatewaySupported, metav1.ConditionTrue, reasonRouteHTTP2Configured,
		"Cluster ingress has HTTP/2 enabled and the gateway Route has an explicit certificate/key; ALPN negotiation has not been probed")
}

// Preserve the existing Ready/Degraded behavior for confirmed HTTP/2 failures.
func (r *DataConnectServiceReconciler) unsupportedGRPCGateway(cr *dchv1alpha1.DataConnectService, reason, degradedReason, message string) {
	r.setCondition(cr, conditionTypeGRPCGatewaySupported, metav1.ConditionFalse, reason, message)
	r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, degradedReason, message)
	r.setCondition(cr, conditionTypeReady, metav1.ConditionFalse, degradedReason, message)
	if cr.Status.Phase == conditionTypeReady {
		cr.Status.Phase = "Not Ready"
	}
}

// http2Enabled checks the cluster default and IngressController annotations.
// This retains the controller's existing best-effort HTTP/2 check; it does not
// establish that a particular Route actually negotiated ALPN.
func (r *DataConnectServiceReconciler) http2Enabled(ctx context.Context) (enabled, known bool) {
	clusterIngress := &unstructured.Unstructured{}
	clusterIngress.SetGroupVersionKind(schema.GroupVersionKind{Group: openshiftConfigGroup, Version: "v1", Kind: "Ingress"})
	if err := r.Get(ctx, types.NamespacedName{Name: "cluster"}, clusterIngress); err == nil {
		known = true
		if clusterIngress.GetAnnotations()[annotationHTTP2Enable] == valueTrue {
			return true, true
		}
	}

	controllers := &unstructured.UnstructuredList{}
	controllers.SetGroupVersionKind(schema.GroupVersionKind{Group: "operator.openshift.io", Version: "v1", Kind: "IngressControllerList"})
	if err := r.List(ctx, controllers, client.InNamespace("openshift-ingress-operator")); err == nil {
		known = true
		for i := range controllers.Items {
			if controllers.Items[i].GetAnnotations()[annotationHTTP2Enable] == valueTrue {
				return true, true
			}
		}
	}
	return false, known
}

// resolveGatewayHostname returns the hostname clients should use to reach the
// gateway, preferring sources whose value is client-usable over the raw LB
// address that Gateway status.addresses carries:
//
//  1. Gateway spec.listeners[*].hostname (first non-empty, non-wildcard) --
//     the hostname Envoy's filter chains match on SNI and DNS points at in
//     LoadBalancer mode; connections with any other SNI are dropped.
//  2. spec.host of the Route the platform operator creates for the gateway in
//     OcpRoute mode (same name and namespace as the Gateway) -- the
//     router-assigned hostname.
//  3. Gateway status.addresses[0].value -- the raw ELB address; last resort
//     only, since it is not a usable SNI and goes stale when the gateway
//     service is recreated.
//
// Lookups that mean "not there to use" -- the Gateway or Route not existing,
// the API not being installed, and the documented Helm chart whose ClusterRole
// does not yet grant Route reads -- resolve to an empty hostname, not an
// error. Transient lookup failures are returned so the caller can retry
// instead of publishing the fallback address as if it were resolved.
func (r *DataConnectServiceReconciler) resolveGatewayHostname(ctx context.Context, namespace, name string) (string, error) {
	gw := &unstructured.Unstructured{}
	gw.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   gatewayAPIGroup,
		Version: "v1",
		Kind:    gatewayKind,
	})
	if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, gw); err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			// The Gateway (or the Gateway API itself) not being there yet is
			// a normal provisioning state, not a lookup failure.
			return "", nil
		}
		return "", fmt.Errorf("reading Gateway %s/%s: %w", namespace, name, err)
	}

	if hostname := firstListenerHostname(gw); hostname != "" {
		return hostname, nil
	}
	host, err := r.gatewayRouteHost(ctx, namespace, name)
	if err != nil {
		return "", err
	}
	if host != "" {
		return host, nil
	}
	return gatewayStatusAddress(gw), nil
}

// firstListenerHostname returns the first non-empty, non-wildcard listener
// hostname of the Gateway. LoadBalancer-mode RHOAI gateways set one;
// OcpRoute-mode listeners leave it unset because the Route owns the hostname
// instead. Wildcard hostnames (e.g. *.example.com) are skipped: they describe
// what the listener matches, not an address a client can connect to.
func firstListenerHostname(gw *unstructured.Unstructured) string {
	listeners, found, _ := unstructured.NestedSlice(gw.Object, "spec", "listeners")
	if !found {
		return ""
	}
	for _, l := range listeners {
		listener, ok := l.(map[string]any)
		if !ok {
			continue
		}
		hostname, ok := listener["hostname"].(string)
		if !ok || hostname == "" || strings.Contains(hostname, "*") {
			continue
		}
		return hostname
	}
	return ""
}

// getGatewayRoute is shared by hostname resolution and the gRPC support check.
// Callers decide whether a missing or forbidden Route is an error.
func (r *DataConnectServiceReconciler) getGatewayRoute(ctx context.Context, namespace, name string) (*unstructured.Unstructured, error) {
	route := &unstructured.Unstructured{}
	route.SetGroupVersionKind(schema.GroupVersionKind{Group: "route.openshift.io", Version: "v1", Kind: "Route"})
	if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, route); err != nil {
		return nil, err
	}
	return route, nil
}

// gatewayRouteHost returns spec.host of the OpenShift Route the platform
// operator creates for the gateway in OcpRoute mode. The Route shares the
// Gateway's name and namespace. Absent Route, absent Route API, and a
// ClusterRole without Route reads (the documented Helm chart degrade case)
// all return an empty host; any other lookup failure is returned as an error.
func (r *DataConnectServiceReconciler) gatewayRouteHost(ctx context.Context, namespace, name string) (string, error) {
	route, err := r.getGatewayRoute(ctx, namespace, name)
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) || apierrors.IsForbidden(err) {
			return "", nil
		}
		return "", fmt.Errorf("reading Route %s/%s: %w", namespace, name, err)
	}
	host, found, _ := unstructured.NestedString(route.Object, "spec", "host")
	if !found {
		return "", nil
	}
	return host, nil
}

// gatewayStatusAddress returns the first Gateway status address value, the
// pre-existing fallback the raw LB hostname lands in.
func gatewayStatusAddress(gw *unstructured.Unstructured) string {
	addresses, found, _ := unstructured.NestedSlice(gw.Object, "status", "addresses")
	if !found || len(addresses) == 0 {
		return ""
	}
	if addr, ok := addresses[0].(map[string]any); ok {
		if val, ok := addr["value"].(string); ok {
			return val
		}
	}
	return ""
}

// pendingBuiltinDeployments gates the reconcile on the built-in operands
// (REST service and default Flight service). Custom connector deployments are
// checked separately so a broken custom connector cannot block built-in
// reconciliation or flight registration.
func (r *DataConnectServiceReconciler) pendingBuiltinDeployments(ctx context.Context, cr *dchv1alpha1.DataConnectService) (pending, failed []string, err error) {
	return r.pendingDeployments(ctx, cr, []string{
		"dch-" + nameRestService,
		"dch-" + flightServiceResourceName(cr.Name),
	})
}

// pendingDeployments checks the named deployments, not just the ones that
// happen to be present in the cache. Status counters must satisfy the
// desired replica count, so an observed deployment with zero pods is not ready.
func (r *DataConnectServiceReconciler) pendingDeployments(ctx context.Context, cr *dchv1alpha1.DataConnectService, names []string) (pending, failed []string, err error) {
	for _, name := range names {
		var d appsv1.Deployment
		if err := r.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: name}, &d); err != nil {
			if apierrors.IsNotFound(err) {
				pending = append(pending, name)
				continue
			}
			return nil, nil, fmt.Errorf("getting deployment %s: %w", name, err)
		}
		desired := int32(1)
		if d.Spec.Replicas != nil {
			desired = *d.Spec.Replicas
		}
		owner := metav1.GetControllerOf(&d)
		ready := owner != nil && owner.UID == cr.UID && d.DeletionTimestamp.IsZero() && desired > 0 &&
			d.Status.ObservedGeneration >= d.Generation && d.Status.ReadyReplicas >= desired &&
			d.Status.Replicas == desired && d.Status.UpdatedReplicas == desired && d.Status.AvailableReplicas >= desired
		if !ready {
			pending = append(pending, name)
			for _, condition := range d.Status.Conditions {
				if d.Status.ObservedGeneration >= d.Generation &&
					((condition.Type == appsv1.DeploymentProgressing && condition.Status == corev1.ConditionFalse) ||
						(condition.Type == appsv1.DeploymentReplicaFailure && condition.Status == corev1.ConditionTrue)) {
					failed = append(failed, name)
					break
				}
			}
		}
	}
	return pending, failed, nil
}

func isOwnedBy(obj metav1.ObjectMetaAccessor, uid types.UID) bool {
	for _, ref := range obj.GetObjectMeta().GetOwnerReferences() {
		if ref.UID == uid {
			return true
		}
	}
	return false
}

// setGlobalTenants records the labeled global namespaces whose DCH resources
// the Auth CR groups can access.
func (r *DataConnectServiceReconciler) setGlobalTenants(cr *dchv1alpha1.DataConnectService, tenants []string) {
	cr.Status.GlobalTenants = tenants
}

func (r *DataConnectServiceReconciler) setCondition(cr *dchv1alpha1.DataConnectService, condType string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&cr.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             status,
		ObservedGeneration: cr.Generation,
		Reason:             reason,
		Message:            message,
	})
}

// SetupWithManager sets up the controller with the Manager.
func (r *DataConnectServiceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	ownsPredicate := predicate.Or(predicate.GenerationChangedPredicate{}, predicate.LabelChangedPredicate{})

	isPlatformConfig := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return obj.GetName() == platformConfigName
	})

	// Watches:
	//
	// Owns() — controller-managed resources. Deployments also watch health
	// changes; other resources filter on generation or label changes.
	// ConfigMap data-only updates do NOT pass
	// this predicate, but that is fine: controller-rendered ConfigMaps
	// (flight-service-config, rest-service-config, etc.) are only modified
	// during reconcile from Kustomize output, so their hash is computed
	// from the rendered desired state in the same reconcile cycle.
	//
	// Watches(ConfigMap, isPlatformConfig) — the platform configuration
	// ConfigMap (opendatahub-dataconnecthub-config). Not owned by the CR;
	// changes to it may affect rendered manifests.
	//
	// Externally-managed Secrets (TLS serving-certs, database secret) and
	// the CA-bundle ConfigMap (service-ca-bundle, populated by OpenShift
	// service-ca-operator) are NOT explicitly watched. Changes to these
	// resources are detected on the next periodic reconcile (~5 min) via
	// content-hash recomputation in annotateDeploymentsWithContentHash.
	//
	// Watches(Namespace, global namespace label) — labeling or unlabeling a
	// namespace changes status.globalTenants. It does not change the service
	// ConfigMaps; see GlobalNamespaceLabel.
	b := ctrl.NewControllerManagedBy(mgr).
		For(&dchv1alpha1.DataConnectService{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&appsv1.Deployment{}, builder.WithPredicates(deploymentHealthPredicate())).
		Owns(&corev1.Service{}, builder.WithPredicates(ownsPredicate)).
		Owns(&corev1.ConfigMap{}, builder.WithPredicates(ownsPredicate)).
		Owns(&corev1.ServiceAccount{}, builder.WithPredicates(ownsPredicate)).
		Owns(&networkingv1.NetworkPolicy{}, builder.WithPredicates(ownsPredicate)).
		Watches(
			&corev1.ConfigMap{},
			handler.EnqueueRequestsFromMapFunc(r.platformConfigToReconcile),
			builder.WithPredicates(isPlatformConfig),
		)
	// Gateway API is optional. Watch HTTPRoutes only when the CRD is served so
	// clusters without Gateway API support can still start the controller.
	if _, err := mgr.GetRESTMapper().RESTMapping(schema.GroupKind{Group: gatewayAPIGroup, Kind: kindHTTPRoute}, "v1"); err == nil {
		b = b.Owns(&gatewayv1.HTTPRoute{}, builder.WithPredicates(ownsPredicate))
	}
	if r.GlobalNamespaceConfig.Enabled {
		b = b.WatchesRawSource(source.Kind(mgr.GetCache(), &corev1.Namespace{},
			handler.TypedEnqueueRequestsFromMapFunc(func(ctx context.Context, ns *corev1.Namespace) []reconcile.Request {
				return r.platformConfigToReconcile(ctx, ns)
			}),
			labelKeyPredicate[*corev1.Namespace](r.GlobalNamespaceConfig.LabelKey),
		))
	}
	for _, gvk := range []schema.GroupVersionKind{httpRouteGVK, referenceGrantGVK} {
		if !r.kindServed(context.Background(), gvk.Group, gvk.Version, gvk.Kind) {
			continue
		}
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gvk)
		b = b.Watches(obj, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
			// Gateway routes can live outside the CR namespace.
			return r.platformConfigToReconcile(ctx, &corev1.Namespace{})
		}), builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
			return obj.GetLabels()[labelManagedBy] == managedByDCHService
		})))
	}
	return b.Named(managedByDCHService).Complete(r)
}

// Deployment health changes do not increment metadata.generation. Keep them
// alongside spec/label events, without reconciling on unrelated metadata churn.
func deploymentHealthPredicate() predicate.Predicate {
	return predicate.Or(predicate.GenerationChangedPredicate{}, predicate.LabelChangedPredicate{}, predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldDeployment, oldOK := e.ObjectOld.(*appsv1.Deployment)
			newDeployment, newOK := e.ObjectNew.(*appsv1.Deployment)
			return oldOK && newOK && (!reflect.DeepEqual(oldDeployment.Status, newDeployment.Status) ||
				!reflect.DeepEqual(oldDeployment.OwnerReferences, newDeployment.OwnerReferences) ||
				!reflect.DeepEqual(oldDeployment.DeletionTimestamp, newDeployment.DeletionTimestamp))
		},
	})
}

func (r *DataConnectServiceReconciler) platformConfigToReconcile(ctx context.Context, obj client.Object) []reconcile.Request {
	var list dchv1alpha1.DataConnectServiceList
	namespace := obj.GetNamespace()
	if isPlatformManagedConfig(obj) {
		// Placement affects rejected applications outside this namespace too.
		namespace = ""
	}
	if err := r.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		logf.FromContext(ctx).Error(err, "failed to list DataConnectService CRs for ConfigMap trigger")
		return nil
	}
	requests := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		requests = append(requests, reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      list.Items[i].Name,
				Namespace: list.Items[i].Namespace,
			},
		})
	}
	if isPlatformManagedConfig(obj) {
		// A configuration-only request runs capability cleanup/acknowledgment
		// even when no DataConnectService exists.
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: platformConfigName}})
	}
	return requests
}
