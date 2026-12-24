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
	"path/filepath"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	platformtls "github.com/opendatahub-io/odh-platform-utilities/framework/tls"
	configv1 "github.com/openshift/api/config/v1"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

// labelCustomConnector marks resources belonging to a customConnectors entry.
// Its value is the entry name, which lets cleanup find resources of entries
// that were removed from the spec.
const labelCustomConnector = "dataconnecthub.opendatahub.io/custom-connector"

const (
	// flightGRPCHealthPath and flightGRPCServicePath are the gRPC path
	// prefixes the Gateway routes to Flight services.
	flightGRPCHealthPath  = "/grpc.health.v1.Health"
	flightGRPCServicePath = "/arrow.flight.protocol.FlightService"
	connectorRouteHeader  = "x-custom-provider"

	// flightServicePort is the TLS port the flight Service serves.
	flightServicePort = 8443
)

// customConnectorResourceName returns the per-entry instance name embedded in
// every resource of a custom connector deployment. The applied resource names
// additionally carry the kustomize "dch-" name prefix, matching the default
// flight service naming (dch-<crName>-flight).
func customConnectorResourceName(crName, connectorName string) string {
	return crName + "-" + connectorName
}

// customConnectorRouteName returns the HTTPRoute name for a customConnectors
// entry. Like the main service's route (<crName>-route) it carries no
// kustomize name prefix because the route is built in Go, not rendered from
// the base manifests.
func customConnectorRouteName(crName, connectorName string) string {
	return customConnectorResourceName(crName, connectorName) + "-route"
}

// setCustomConnectorLabel marks a resource as belonging to a customConnectors
// entry so the removal sweep can find it.
func setCustomConnectorLabel(obj *unstructured.Unstructured, entryName string) {
	labels := obj.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[labelCustomConnector] = entryName
	obj.SetLabels(labels)
}

// buildCustomConnectorRoutes builds the routing resource that exposes a
// customConnectors entry's flight service through the shared cluster Gateway.
// It is skipped when the Gateway API CRDs are not served. TLS origination from
// the Gateway to the backend Service is owned by the platform, not by the
// controller.
func (r *DataConnectServiceReconciler) buildCustomConnectorRoutes(
	ctx context.Context,
	cr *dchv1alpha1.DataConnectService,
	entry *dchv1alpha1.CustomConnector,
	gw dchv1alpha1.Gateway,
	serviceName string,
) []*unstructured.Unstructured {
	log := logf.FromContext(ctx)
	routes := make([]*unstructured.Unstructured, 0, 1)

	if r.kindServed(ctx, gatewayAPIGroup, "v1", kindHTTPRoute) {
		route := buildCustomConnectorHTTPRoute(
			cr.Name,
			entry.Name,
			serviceName,
			customConnectorRoutingKey(entry),
			gw,
		)
		setCustomConnectorLabel(route, entry.Name)
		routes = append(routes, route)
	} else {
		log.Info("Custom connector: Gateway API CRDs not installed, skipping HTTPRoute creation", "entry", entry.Name)
	}

	return routes
}

// buildCustomConnectorHTTPRoute builds an HTTPRoute that selects the entry by
// connector header while sharing the Gateway's hostname scope with the REST
// and default Flight routes. The route is assembled as structured data, never
// as a YAML string: routingKey and the Gateway reference come from the CR
// spec, and a value must never be able to alter the route's structure
// (CWE-74); a malformed value surfaces as an API server validation error on
// the HTTPRoute instead.
func buildCustomConnectorHTTPRoute(
	crName, entryName, serviceName, routingKey string,
	gw dchv1alpha1.Gateway,
) *unstructured.Unstructured {
	match := func(path string) map[string]any {
		return map[string]any{
			"path": map[string]any{
				"type":        "PathPrefix",
				envValueField: path,
			},
			"headers": []any{map[string]any{
				resourceNameField: connectorRouteHeader,
				envValueField:     routingKey,
			}},
		}
	}
	route := &unstructured.Unstructured{Object: map[string]any{
		apiVersionField:  gatewayAPIGroup + "/v1",
		gatewayKindField: kindHTTPRoute,
		"metadata": map[string]any{
			resourceNameField: customConnectorRouteName(crName, entryName),
			"labels":          map[string]any{"app.kubernetes.io/part-of": "data-connect-hub"},
		},
		gatewaySpecField: map[string]any{
			"parentRefs": []any{map[string]any{
				groupField:        gatewayAPIGroup,
				gatewayKindField:  "Gateway",
				resourceNameField: gw.Name,
				namespaceField:    gw.Namespace,
			}},
			"rules": []any{map[string]any{
				"matches": []any{match(flightGRPCHealthPath), match(flightGRPCServicePath)},
				"backendRefs": []any{map[string]any{
					groupField:        "",
					gatewayKindField:  "Service",
					resourceNameField: serviceName,
					"port":            int64(flightServicePort),
					"weight":          int64(1),
				}},
			}},
		},
	}}
	return route
}

// customConnectorRoutingKey returns the value used by the Gateway header match
// and by Flight clients to select this connector's backend.
func customConnectorRoutingKey(entry *dchv1alpha1.CustomConnector) string {
	if entry.ConnectionType != nil && entry.ConnectionType.Provider != "" {
		return entry.ConnectionType.Provider
	}
	return entry.Name
}

// validateCustomConnectorRoutingKeys rejects customConnectors entries whose
// effective Gateway routing keys collide. The Gateway matches the
// x-custom-provider header against the effective provider
// (connectionType.provider, or the entry name when absent), so two entries
// sharing a key would produce routes with identical matches and requests for
// one instance could reach the other instance's backend (CWE-441).
func validateCustomConnectorRoutingKeys(cr *dchv1alpha1.DataConnectService) error {
	seen := make(map[string]string, len(cr.Spec.CustomConnectors))
	for i := range cr.Spec.CustomConnectors {
		entry := &cr.Spec.CustomConnectors[i]
		key := customConnectorRoutingKey(entry)
		if previous, ok := seen[key]; ok {
			return fmt.Errorf(
				"customConnectors entries %s and %s share the effective provider %q used for Gateway routing: each entry needs a unique connectionType.provider that collides with no other entry name or provider",
				previous, entry.Name, key)
		}
		seen[key] = entry.Name
	}
	return nil
}

// validateCustomConnectorNameLengths rejects entries whose derived resource
// names would exceed the Kubernetes Service name limit. The rendered Service
// is <dch-><crName>-<entry>; the CRD cannot bound the combined length because
// it does not know the DataConnectService name, so an oversized combination
// must fail reconciliation with an actionable error rather than an API
// server apply error that leaves an entry partially applied.
func validateCustomConnectorNameLengths(cr *dchv1alpha1.DataConnectService) error {
	const maxServiceNameLength = 63
	available := maxServiceNameLength - len(kustomizeNamePrefix) - len("-")
	for i := range cr.Spec.CustomConnectors {
		entry := &cr.Spec.CustomConnectors[i]
		if used := len(cr.Name) + len(entry.Name); used > available {
			return fmt.Errorf(
				"customConnectors entry %s: the DataConnectService name and the connector name together use %d of the %d characters available for the derived Service name; shorten either name",
				entry.Name, used, available)
		}
	}
	return nil
}

// validateCustomConnectorReservedNames rejects entries whose derived
// resource names collide with the default Flight service. Both names are
// built from the DataConnectService name, so an entry named flight shares
// every rendered object with the default service (CWE-694): the applies
// overwrite each other, and removing the entry would unregister the default
// service's REST registration. Comparing the derived names instead of a
// hardcoded string keeps the check correct for any future crName-derived
// resource names.
func validateCustomConnectorReservedNames(cr *dchv1alpha1.DataConnectService) error {
	for i := range cr.Spec.CustomConnectors {
		entry := &cr.Spec.CustomConnectors[i]
		if customConnectorResourceName(cr.Name, entry.Name) == flightServiceResourceName(cr.Name) {
			return fmt.Errorf(
				"customConnectors entry %s collides with the default Flight service: both derive the resource name %s; choose a different connector name",
				entry.Name, flightServiceResourceName(cr.Name))
		}
	}
	return nil
}

// customConnectorOverrides projects the slim per-entry service config onto the
// ServiceOverrides shape the rendering helpers consume. The dropped pod-spec
// fields are left nil, for which those helpers generate no patches.
func customConnectorOverrides(entry *dchv1alpha1.CustomConnector) *dchv1alpha1.ServiceOverrides {
	if entry.ServiceConfig == nil {
		return nil
	}
	return &dchv1alpha1.ServiceOverrides{
		Replicas:        entry.ServiceConfig.Replicas,
		Resources:       entry.ServiceConfig.Resources,
		ImagePullPolicy: entry.ServiceConfig.ImagePullPolicy,
		Connectors:      entry.ServiceConfig.Connectors,
	}
}

// reconcileCustomConnectors independently reconciles each customConnectors
// entry, removes partial resources for failed entries, and sweeps entries that
// were removed from the spec.
func (r *DataConnectServiceReconciler) reconcileCustomConnectors(
	ctx context.Context,
	cr *dchv1alpha1.DataConnectService,
	platCfg *platformConfig,
) (map[string]bool, error) {
	if err := validateCustomConnectorRoutingKeys(cr); err != nil {
		return nil, err
	}
	if err := validateCustomConnectorNameLengths(cr); err != nil {
		return nil, err
	}
	if err := validateCustomConnectorReservedNames(cr); err != nil {
		return nil, err
	}

	log := logf.FromContext(ctx)

	var manifestPath string
	var tlsProfileSpec configv1.TLSProfileSpec
	var gw dchv1alpha1.Gateway
	if len(cr.Spec.CustomConnectors) > 0 {
		manifestPath = filepath.Join(r.ManifestsPath, "base")
		if r.openShiftMonitoringAvailable(ctx) {
			manifestPath = filepath.Join(r.ManifestsPath, "overlays", "openshift")
		}

		tlsProfile, err := platformtls.LoadWithAdherence(ctx, r.Client)
		if err != nil {
			reconcileErr := fmt.Errorf("resolving cluster TLS profile: %w", err)
			if cleanupErr := r.deleteRemovedCustomConnectors(ctx, cr); cleanupErr != nil {
				reconcileErr = errors.Join(reconcileErr, fmt.Errorf("cleaning up removed custom connectors: %w", cleanupErr))
			}
			return nil, reconcileErr
		}
		tlsProfileSpec = tlsProfile.Spec
		gw = r.resolveGateway(cr, platCfg)
	}

	reconciled := make(map[string]bool, len(cr.Spec.CustomConnectors))
	failed := make(map[string]bool)
	var reconcileErrs []error
	for i := range cr.Spec.CustomConnectors {
		entry := &cr.Spec.CustomConnectors[i]
		if err := r.reconcileCustomConnector(ctx, cr, platCfg, gw, entry, manifestPath, tlsProfileSpec); err != nil {
			failed[entry.Name] = true
			reconcileErrs = append(reconcileErrs, fmt.Errorf("custom connector %s: %w", entry.Name, err))
			continue
		}
		reconciled[entry.Name] = true
		log.Info("Custom connector: reconciled", "entry", entry.Name, "namespace", cr.Namespace)
	}

	if err := r.deleteCustomConnectorsNotDesired(ctx, cr, reconciled, failed); err != nil {
		reconcileErrs = append(reconcileErrs, fmt.Errorf("cleaning up failed or removed custom connectors: %w", err))
	}

	// The general Gateway sweep ran before the per-entry work. Repeat it with
	// only successfully reconciled entries desired so routes for failed entries
	// are removed along with their workloads.
	if len(cr.Spec.CustomConnectors) > 0 {
		cleanupCR := *cr
		cleanupCR.Spec.CustomConnectors = nil
		for i := range cr.Spec.CustomConnectors {
			entry := cr.Spec.CustomConnectors[i]
			if !failed[entry.Name] {
				cleanupCR.Spec.CustomConnectors = append(cleanupCR.Spec.CustomConnectors, entry)
			}
		}
		routeNamespace := gw.RouteNamespace
		if routeNamespace == "" {
			routeNamespace = cr.Namespace
		}
		if err := r.deleteGatewayRoutes(ctx, &cleanupCR, routeNamespace); err != nil {
			reconcileErrs = append(reconcileErrs, fmt.Errorf("cleaning up failed custom connector routes: %w", err))
		}
	}

	return reconciled, errors.Join(reconcileErrs...)
}

func (r *DataConnectServiceReconciler) reconcileCustomConnector(
	ctx context.Context,
	cr *dchv1alpha1.DataConnectService,
	platCfg *platformConfig,
	gw dchv1alpha1.Gateway,
	entry *dchv1alpha1.CustomConnector,
	manifestPath string,
	tlsProfileSpec configv1.TLSProfileSpec,
) error {
	resources, routes, err := r.renderCustomConnectorResources(ctx, cr, platCfg, gw, entry, manifestPath, tlsProfileSpec)
	if err != nil {
		return fmt.Errorf("rendering resources: %w", err)
	}

	if err := r.annotateDeploymentsWithContentHash(ctx, resources, cr.Namespace); err != nil {
		return fmt.Errorf("annotating deployments with content hash: %w", err)
	}

	if err := r.applyResources(ctx, cr, cr.Namespace, resources); err != nil {
		return fmt.Errorf("applying resources: %w", err)
	}

	// The route follows the main HTTPRoute's placement: it stays beside the
	// operands unless Gateway routes are pinned to a separate route namespace,
	// where per-backend ReferenceGrants authorize the cross-namespace hop.
	remaining, err := r.reconcileRoutePlacement(ctx, cr, gw, customConnectorResourceName(cr.Name, entry.Name), entry.Name, routes)
	if err != nil {
		return fmt.Errorf("routing: %w", err)
	}
	if err := r.applyResources(ctx, cr, cr.Namespace, remaining); err != nil {
		return fmt.Errorf("applying routes: %w", err)
	}
	if err := r.ensureCustomConnectorIDCT(ctx, cr, entry); err != nil {
		return fmt.Errorf("ensuring connection type: %w", err)
	}
	return nil
}

// renderCustomConnectorResources renders the standard manifests with the
// entry's image and overrides, keeps only the flight-service resources, and
// renames them to the per-entry instance name. The HTTPRoute is returned
// separately so it can follow the Gateway route placement.
func (r *DataConnectServiceReconciler) renderCustomConnectorResources(
	ctx context.Context,
	cr *dchv1alpha1.DataConnectService,
	platCfg *platformConfig,
	gw dchv1alpha1.Gateway,
	entry *dchv1alpha1.CustomConnector,
	manifestPath string,
	tlsSpec configv1.TLSProfileSpec,
) ([]*unstructured.Unstructured, []*unstructured.Unstructured, error) {
	patches := buildServicePatches(nameFlightService, nameFlightServiceContainer, customConnectorOverrides(entry))

	params := map[string]string{
		RelatedImageRestService:   r.RestImage,
		RelatedImageFlightService: entry.Image,
		RelatedImageKubeRbacProxy: r.KubeRbacProxyImage,
		paramsGatewayName:         gw.Name,
		paramsGatewayNamespace:    gw.Namespace,
		paramsOperandNamespace:    cr.Namespace,
	}
	if r.ControllerNamespace != "" {
		params[paramsControllerNamespace] = r.ControllerNamespace
	}

	resources, err := renderKustomization(r.ManifestsPath, manifestPath, patches, params)
	if err != nil {
		return nil, nil, fmt.Errorf("rendering manifests: %w", err)
	}

	instanceName := customConnectorResourceName(cr.Name, entry.Name)

	filtered := make([]*unstructured.Unstructured, 0, 10)
	for _, obj := range resources {
		if !isFlightServiceResource(obj) {
			continue
		}
		renameFlightServiceResource(obj, instanceName)
		setCustomConnectorLabel(obj, entry.Name)
		filtered = append(filtered, obj)
	}

	// The routing resources point the Gateway at the rendered Service.
	serviceName := findFlightServiceName(filtered)
	if serviceName == "" {
		return nil, nil, fmt.Errorf("flight Service not found in rendered resources")
	}

	// The default Flight service of this DataConnectService discovers the
	// registered custom Flight services without a tenant header, so its
	// ServiceAccount is the identity the custom config must exempt.
	discoveryServiceAccount := flightServiceAccountName(cr.Name)

	if err := setConfigMapDiscoveryIdentity(filtered, cr.Namespace, discoveryServiceAccount, instanceName); err != nil {
		return nil, nil, fmt.Errorf("setting discovery service account: %w", err)
	}

	if err := allowDiscoveryIngress(filtered, cr.Namespace, cr.Name); err != nil {
		return nil, nil, fmt.Errorf("allowing discovery ingress: %w", err)
	}

	if err := setConfigMapGlobalTenants(filtered, []string{cr.Namespace}); err != nil {
		return nil, nil, fmt.Errorf("setting config namespace: %w", err)
	}
	if err := setConfigMapFlightTLSProfile(ctx, filtered, instanceName, tlsSpec); err != nil {
		return nil, nil, fmt.Errorf("setting flight TLS profile: %w", err)
	}
	if err := setConfigMapFlightConnectorSettings(filtered, instanceName, customConnectorOverrides(entry)); err != nil {
		return nil, nil, fmt.Errorf("setting connector configuration: %w", err)
	}

	reconcileTraceEnv(filtered, cr.Spec.Trace, nameFlightServiceContainer)
	reconcileAuditEnv(filtered, cr.Spec.Audit, nameFlightServiceContainer)

	audiences := r.resolveTokenReviewAudiences(cr, platCfg)
	if len(audiences) > 0 {
		if _, err := setConfigMapAudiences(filtered, audiences); err != nil {
			return nil, nil, fmt.Errorf("setting token review audiences: %w", err)
		}
	}

	routes := r.buildCustomConnectorRoutes(ctx, cr, entry, gw, serviceName)
	return filtered, routes, nil
}

// findFlightServiceName returns the name of the flight Service in the
// rendered resource slice, or an empty string when there is none.
func findFlightServiceName(resources []*unstructured.Unstructured) string {
	for _, obj := range resources {
		if obj.GetKind() == kindService {
			return obj.GetName()
		}
	}
	return ""
}

// ensureCustomConnectorIDCT creates an InitDataConnectionType for an entry
// that declares a connectionType, before its flight service registers and the
// connection-type audit runs.
func (r *DataConnectServiceReconciler) ensureCustomConnectorIDCT(ctx context.Context, cr *dchv1alpha1.DataConnectService, entry *dchv1alpha1.CustomConnector) error {
	if entry.ConnectionType == nil {
		return nil
	}
	log := logf.FromContext(ctx)
	name := customConnectorResourceName(cr.Name, entry.Name)
	existing := &dchv1alpha1.InitDataConnectionType{}
	key := types.NamespacedName{Name: name, Namespace: cr.Namespace}
	if err := r.Get(ctx, key, existing); err == nil {
		log.Info("Custom connector: InitDataConnectionType already exists", "entry", entry.Name)
		return nil
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("getting InitDataConnectionType %s: %w", name, err)
	}

	idct := &dchv1alpha1.InitDataConnectionType{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: cr.Namespace,
			Labels: map[string]string{
				labelManagedBy:       managedByDCHService,
				labelCustomConnector: entry.Name,
			},
		},
		Spec: buildCustomConnectorIDCTSpec(entry),
	}
	// The owner reference lets GC remove the IDCT with the CR even if
	// the finalizer's explicit cleanup is skipped.
	if err := controllerutil.SetControllerReference(cr, idct, r.Scheme); err != nil {
		return fmt.Errorf("setting owner reference on InitDataConnectionType: %w", err)
	}
	// SetControllerReference is called above; the rule cannot match it
	// through the if-init statements.
	// nosemgrep: go-kubernetes-client-no-owner-reference
	if err := r.Create(ctx, idct); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("creating InitDataConnectionType %s: %w", name, err)
	}
	log.Info("Custom connector: created InitDataConnectionType", "entry", entry.Name, "instance", name, "namespace", cr.Namespace)
	return nil
}

// buildCustomConnectorIDCTSpec maps a customConnectors entry onto an
// InitDataConnectionType spec, defaulting name and provider to the entry name.
// The IDCT controller is one-shot: updates to connectionType after the type is
// registered are not re-synced, matching the built-in connection types.
func buildCustomConnectorIDCTSpec(entry *dchv1alpha1.CustomConnector) dchv1alpha1.InitDataConnectionTypeSpec {
	ct := entry.ConnectionType
	spec := dchv1alpha1.InitDataConnectionTypeSpec{
		Name:              entry.Name,
		Provider:          entry.Name,
		Label:             ct.Label,
		Description:       ct.Description,
		CredentialsFields: []dchv1alpha1.CredentialsField{},
		Tags:              ct.Tags,
	}
	if ct.CredentialsFields != nil {
		spec.CredentialsFields = ct.CredentialsFields
	}
	if ct.Name != "" {
		spec.Name = ct.Name
	}
	if ct.Provider != "" {
		spec.Provider = ct.Provider
	}
	return spec
}

// customConnectorState carries the custom connector path's health through a
// reconcile so the built-in path never depends on it.
type customConnectorState struct {
	// reconcileErr is set when rendering or applying custom connector
	// resources failed.
	reconcileErr error
	// registrationErr is set when registering a custom flight service with
	// the REST service failed.
	registrationErr error
	// ready maps each customConnectors entry name to its deployment
	// readiness and gates per-entry flight service registration.
	ready map[string]bool
	// pending and failed list entry deployments that are not ready and
	// deployments that reported a terminal failure, respectively.
	pending, failed []string
}

// assessCustomConnectors reconciles the custom connector resources and
// reports their deployment readiness. Failures are folded into the returned
// state so the built-in path never depends on the custom connector path.
func (r *DataConnectServiceReconciler) assessCustomConnectors(ctx context.Context, cr *dchv1alpha1.DataConnectService, platCfg *platformConfig) customConnectorState {
	log := logf.FromContext(ctx)
	state := customConnectorState{}
	reconciled, reconcileErr := r.reconcileCustomConnectors(ctx, cr, platCfg)
	if reconcileErr != nil {
		state.reconcileErr = reconcileErr
		log.Error(reconcileErr, "Custom connector: failed to reconcile")
	}
	if reconciled == nil {
		return state
	}
	readyCR := *cr
	readyCR.Spec.CustomConnectors = make([]dchv1alpha1.CustomConnector, 0, len(reconciled))
	for i := range cr.Spec.CustomConnectors {
		entry := cr.Spec.CustomConnectors[i]
		if reconciled[entry.Name] {
			readyCR.Spec.CustomConnectors = append(readyCR.Spec.CustomConnectors, entry)
		}
	}
	ready, pending, failed, err := r.customConnectorDeploymentReadiness(ctx, &readyCR)
	if err != nil {
		state.reconcileErr = errors.Join(state.reconcileErr, fmt.Errorf("checking custom connector deployments: %w", err))
		log.Error(state.reconcileErr, "Custom connector: failed to check deployment readiness")
		return state
	}
	state.ready, state.pending, state.failed = ready, pending, failed
	return state
}

// customConnectorDeploymentReadiness reports, per customConnectors entry,
// whether its deployment is ready. Entries whose deployment is missing or not
// yet ready are returned as pending; failed marks deployments that reported a
// terminal condition, for example an image pull failure.
func (r *DataConnectServiceReconciler) customConnectorDeploymentReadiness(ctx context.Context, cr *dchv1alpha1.DataConnectService) (ready map[string]bool, pending, failed []string, err error) {
	names := make([]string, 0, len(cr.Spec.CustomConnectors))
	for i := range cr.Spec.CustomConnectors {
		names = append(names, "dch-"+customConnectorResourceName(cr.Name, cr.Spec.CustomConnectors[i].Name))
	}
	pending, failed, err = r.pendingDeployments(ctx, cr, names)
	if err != nil {
		return nil, nil, nil, err
	}
	notReady := make(map[string]bool, len(pending))
	for _, name := range pending {
		notReady[name] = true
	}
	ready = make(map[string]bool, len(cr.Spec.CustomConnectors))
	for i := range cr.Spec.CustomConnectors {
		name := "dch-" + customConnectorResourceName(cr.Name, cr.Spec.CustomConnectors[i].Name)
		ready[cr.Spec.CustomConnectors[i].Name] = !notReady[name]
	}
	return ready, pending, failed, nil
}

// setCustomConnectorDegradedCondition overlays custom connector failures on
// the Degraded condition without touching built-in readiness. Call it after
// the built-in condition writes, and only where the built-in services are not
// themselves degraded, so the built-in message keeps precedence. While the
// built-in deployments are still starting (builtinReady is false), a merely
// pending custom deployment is normal startup and does not degrade.
func (r *DataConnectServiceReconciler) setCustomConnectorDegradedCondition(cr *dchv1alpha1.DataConnectService, custom customConnectorState, builtinReady bool) {
	reason, message := "", ""
	switch {
	case custom.reconcileErr != nil:
		reason, message = "CustomConnectorError", custom.reconcileErr.Error()
	case custom.registrationErr != nil:
		reason, message = "FlightRegistrationError", custom.registrationErr.Error()
	case len(custom.failed) > 0:
		reason, message = "CustomConnectorUnavailable", fmt.Sprintf("Custom connector deployments failed: %v", custom.failed)
	case builtinReady && len(custom.pending) > 0:
		reason, message = "CustomConnectorUnavailable", fmt.Sprintf("Waiting for custom connector deployments: %v", custom.pending)
	}
	if reason == "" {
		return
	}
	r.setCondition(cr, conditionTypeDegraded, metav1.ConditionTrue, reason, message)
}

// registerCustomFlightServices registers every customConnectors entry whose
// deployment is ready. Deployment readiness and registration failures are
// per-entry: one entry's broken deployment or failed registration cannot
// block the others or the built-in flight service. Registration failures are
// collected and returned as one joined error, so the caller can degrade the
// instance after every ready entry was attempted. Only entries whose resources
// and routes reconciled successfully are assessed and registered, so a failed
// entry cannot block another entry. A conflict is treated as idempotent
// success: the registration (name, namespace) pair is deterministic, so a
// stale row from a previous incarnation of the same entry points at the same
// URL. Removing an entry unregisters its flight service by name; see
// deleteRemovedCustomConnectors.
func (r *DataConnectServiceReconciler) registerCustomFlightServices(ctx context.Context, cr *dchv1alpha1.DataConnectService, ready map[string]bool) error {
	if r.FlightServiceClient == nil {
		return nil
	}
	log := logf.FromContext(ctx)
	var regErrs []error

	for i := range cr.Spec.CustomConnectors {
		entry := &cr.Spec.CustomConnectors[i]
		if !ready[entry.Name] {
			log.Info("Custom connector: skipping flight service registration, deployment not ready",
				"entry", entry.Name)
			continue
		}
		instanceName := customConnectorResourceName(cr.Name, entry.Name)
		flightFQDN := fmt.Sprintf("dch-%s.%s.svc", instanceName, cr.Namespace)
		internalURL := fmt.Sprintf("https://%s:8443", flightFQDN)

		fs := FlightServiceRegistration{
			Name:        instanceName,
			Namespace:   cr.Namespace,
			ExternalURL: internalURL,
			InternalURL: internalURL,
			Status:      FlightServiceStatus{Ready: true},
		}

		if err := r.FlightServiceClient.RegisterFlightService(ctx, cr.Namespace, fs); err != nil {
			if errors.Is(err, ErrConflict) {
				log.Info("Custom connector: flight service already registered",
					"entry", entry.Name, "instance", instanceName, "provider", customConnectorRoutingKey(entry))
				continue
			}
			log.Error(err, "Custom connector: failed to register flight service",
				"entry", entry.Name, "instance", instanceName, "provider", customConnectorRoutingKey(entry))
			regErrs = append(regErrs, fmt.Errorf("registering custom connector flight service %s: %w", instanceName, err))
			continue
		}
		log.Info("Custom connector: registered flight service",
			"entry", entry.Name, "instance", instanceName, "provider", customConnectorRoutingKey(entry))
	}
	return errors.Join(regErrs...)
}

// deleteRemovedCustomConnectors deletes the resources and InitDataConnectionType
// of entries that are no longer present in the spec. Server-side apply does not
// delete resources that stop being rendered, so removal needs this explicit
// pass. Resources are identified by the custom-connector label; the flight
// service registration is unregistered by name, while the connection type in
// the REST database is left in place (the REST API exposes no delete-by-name
// for connection types), and re-adding the entry re-registers idempotently.
func (r *DataConnectServiceReconciler) deleteRemovedCustomConnectors(ctx context.Context, cr *dchv1alpha1.DataConnectService) error {
	desired := make(map[string]bool, len(cr.Spec.CustomConnectors))
	for i := range cr.Spec.CustomConnectors {
		desired[cr.Spec.CustomConnectors[i].Name] = true
	}
	return r.deleteCustomConnectorsNotDesired(ctx, cr, desired, nil)
}

// deleteCustomConnectorsNotDesired also unregisters entries in failed,
// including failed entries whose Deployment may never have been created.
func (r *DataConnectServiceReconciler) deleteCustomConnectorsNotDesired(ctx context.Context, cr *dchv1alpha1.DataConnectService, desired, failed map[string]bool) error {
	log := logf.FromContext(ctx)
	var cleanupErrs []error

	var idctList dchv1alpha1.InitDataConnectionTypeList
	removed := make(map[string]bool)
	if err := r.List(ctx, &idctList, client.InNamespace(cr.Namespace), client.HasLabels{labelCustomConnector}); err != nil {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("listing custom connector connection types: %w", err))
	} else {
		for i := range idctList.Items {
			entryName := idctList.Items[i].Labels[labelCustomConnector]
			if entryName != "" && !desired[entryName] {
				removed[entryName] = true
			}
		}
	}
	deployList := &appsv1.DeploymentList{}
	if err := r.List(ctx, deployList, client.InNamespace(cr.Namespace), client.HasLabels{labelCustomConnector}); err != nil {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("listing custom connector deployments: %w", err))
	} else {
		for i := range deployList.Items {
			entryName := deployList.Items[i].Labels[labelCustomConnector]
			if entryName != "" && !desired[entryName] {
				removed[entryName] = true
			}
		}
	}
	for entryName := range failed {
		removed[entryName] = true
	}
	cleanupDesired := make(map[string]bool, len(desired))
	for entryName := range desired {
		if !failed[entryName] {
			cleanupDesired[entryName] = true
		}
	}
	if r.FlightServiceClient != nil {
		for entryName := range removed {
			instanceName := customConnectorResourceName(cr.Name, entryName)
			if err := r.FlightServiceClient.DeleteFlightService(ctx, cr.Namespace, instanceName); err != nil {
				cleanupErrs = append(cleanupErrs, fmt.Errorf("unregistering custom connector flight service %s: %w", instanceName, err))
				if !desired[entryName] && !failed[entryName] {
					// Keep a labeled resource as the retry anchor until the
					// external registration is successfully removed.
					cleanupDesired[entryName] = true
				}
				continue
			}
			log.Info("Custom connector: unregistered flight service", "entry", entryName, "instance", instanceName)
		}
	}

	listOpts := []client.ListOption{
		client.InNamespace(cr.Namespace),
		client.HasLabels{labelCustomConnector},
	}

	if len(deployList.Items) > 0 {
		if err := deleteRemovedCustomConnectorObjects(ctx, r.Client, asObjects(deployList.Items), cleanupDesired); err != nil {
			cleanupErrs = append(cleanupErrs, err)
		}
	}
	cleanupErrs = append(cleanupErrs, r.deleteRemovedNamespacedCustomConnectorResources(ctx, listOpts, cleanupDesired)...)

	if err := r.deleteRemovedCustomConnectorGatewayResources(ctx, cr, cleanupDesired); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}

	crbList := &rbacv1.ClusterRoleBindingList{}
	if err := r.List(ctx, crbList, client.HasLabels{labelCustomConnector}); err != nil {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("listing custom connector cluster role bindings: %w", err))
	} else {
		ownedCRBs := make([]client.Object, 0, len(crbList.Items))
		for i := range crbList.Items {
			if isOwnedBy(&crbList.Items[i], cr.UID) {
				ownedCRBs = append(ownedCRBs, &crbList.Items[i])
			}
		}
		if err := deleteRemovedCustomConnectorObjects(ctx, r.Client, ownedCRBs, cleanupDesired); err != nil {
			cleanupErrs = append(cleanupErrs, err)
		}
	}

	// Remove the InitDataConnectionType of removed entries. Deleting the CR
	// does not delete the connection type in the REST database.
	if err := deleteRemovedCustomConnectorObjects(ctx, r.Client, asObjects(idctList.Items), cleanupDesired); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}

	return errors.Join(cleanupErrs...)
}

func (r *DataConnectServiceReconciler) deleteRemovedNamespacedCustomConnectorResources(ctx context.Context, listOpts []client.ListOption, desired map[string]bool) []error {
	var cleanupErrs []error

	svcList := &corev1.ServiceList{}
	if err := r.List(ctx, svcList, listOpts...); err != nil {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("listing custom connector services: %w", err))
	} else if err := deleteRemovedCustomConnectorObjects(ctx, r.Client, asObjects(svcList.Items), desired); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}

	cmList := &corev1.ConfigMapList{}
	if err := r.List(ctx, cmList, listOpts...); err != nil {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("listing custom connector configmaps: %w", err))
	} else if err := deleteRemovedCustomConnectorObjects(ctx, r.Client, asObjects(cmList.Items), desired); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}

	saList := &corev1.ServiceAccountList{}
	if err := r.List(ctx, saList, listOpts...); err != nil {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("listing custom connector service accounts: %w", err))
	} else if err := deleteRemovedCustomConnectorObjects(ctx, r.Client, asObjects(saList.Items), desired); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}

	npList := &networkingv1.NetworkPolicyList{}
	if err := r.List(ctx, npList, listOpts...); err != nil {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("listing custom connector network policies: %w", err))
	} else if err := deleteRemovedCustomConnectorObjects(ctx, r.Client, asObjects(npList.Items), desired); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}

	return cleanupErrs
}

// deleteRemovedCustomConnectorGatewayResources deletes the HTTPRoute and
// ReferenceGrant resources of removed custom connector entries. The Gateway
// API is an optional cluster dependency, so clusters that do not serve its
// CRDs are tolerated. Routes pinned to a separate gateway route namespace
// are swept by deleteGatewayRoutes through the desired route names; this
// label sweep covers the same-namespace placement and the ReferenceGrants,
// which always live in the CR namespace.
func (r *DataConnectServiceReconciler) deleteRemovedCustomConnectorGatewayResources(
	ctx context.Context,
	cr *dchv1alpha1.DataConnectService,
	desired map[string]bool,
) error {
	listOpts := []client.ListOption{
		client.InNamespace(cr.Namespace),
		client.HasLabels{labelCustomConnector},
	}

	kinds := []schema.GroupVersionKind{
		{Group: gatewayAPIGroup, Version: "v1", Kind: kindHTTPRoute},
		referenceGrantGVK,
	}
	for _, gvk := range kinds {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   gvk.Group,
			Version: gvk.Version,
			Kind:    gvk.Kind + "List",
		})
		if err := r.List(ctx, list, listOpts...); err != nil {
			if meta.IsNoMatchError(err) {
				continue
			}
			return fmt.Errorf("listing custom connector %s resources: %w", gvk.Kind, err)
		}
		if err := deleteRemovedCustomConnectorObjects(ctx, r.Client, asObjects(list.Items), desired); err != nil {
			return err
		}
	}
	return nil
}

// deleteRemovedCustomConnectorObjects deletes the listed objects whose
// custom-connector label does not name an entry in the current spec.
func deleteRemovedCustomConnectorObjects(
	ctx context.Context,
	c client.Client,
	objs []client.Object,
	desired map[string]bool,
) error {
	log := logf.FromContext(ctx)
	var deleteErrs []error
	for _, obj := range objs {
		if desired[obj.GetLabels()[labelCustomConnector]] {
			continue
		}
		if err := c.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
			deleteErrs = append(deleteErrs, fmt.Errorf("deleting %s %s: %w", obj.GetObjectKind().GroupVersionKind().Kind, obj.GetName(), err))
			continue
		}
		log.Info("Custom connector: deleted resource",
			"entry", obj.GetLabels()[labelCustomConnector],
			"kind", obj.GetObjectKind().GroupVersionKind().Kind,
			"resource", obj.GetName())
	}
	return errors.Join(deleteErrs...)
}

// asObjects converts a slice of API object values into client.Objects.
func asObjects[T any, PT interface {
	*T
	client.Object
}](items []T) []client.Object {
	objs := make([]client.Object, 0, len(items))
	for i := range items {
		objs = append(objs, PT(&items[i]))
	}
	return objs
}
