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
	"bufio"
	"context"
	"crypto/sha256"
	cryptotls "crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	platformtls "github.com/opendatahub-io/odh-platform-utilities/framework/tls"
	configv1 "github.com/openshift/api/config/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	apimachtypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/kustomize/api/krusty"
	kustypes "sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/filesys"
	"sigs.k8s.io/kustomize/kyaml/resid"
	sigyaml "sigs.k8s.io/yaml"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

// --- Kustomize rendering ---

const (
	resourceNameField = "name"
	imageField        = "image"
	envValueField     = "value"

	// RelatedImageRestService is the env var and params.env key for the REST image.
	RelatedImageRestService = "RELATED_IMAGE_ODH_DATA_CONNECT_HUB_REST_IMAGE"
	// RelatedImageFlightService is the env var and params.env key for the Flight image.
	RelatedImageFlightService = "RELATED_IMAGE_ODH_DATA_CONNECT_HUB_FLIGHT_IMAGE"
	// RelatedImageKubeRbacProxy is the env var and params.env key for the kube-rbac-proxy image.
	RelatedImageKubeRbacProxy = "RELATED_IMAGE_ODH_KUBE_RBAC_PROXY_IMAGE"

	// paramsGatewayName and friends are params.env keys shared by every
	// Kustomize render.
	paramsGatewayName         = "GATEWAY_NAME"
	paramsGatewayNamespace    = "GATEWAY_NAMESPACE"
	paramsOperandNamespace    = "OPERAND_NAMESPACE"
	paramsControllerNamespace = "CONTROLLER_NAMESPACE"
)

// renderKustomization builds the kustomization at diskPath. The whole of
// rootPath is staged in memory first, not just diskPath, so that a kustomization
// may reference resources outside its own directory (overlays/openshift pulls in
// ../../base). rootPath must contain diskPath. params override values in the
// staged base/params.env before Kustomize resolves replacements.
func renderKustomization(rootPath, diskPath string, patches []kustypes.Patch, params map[string]string) ([]*unstructured.Unstructured, error) {
	absPath, err := filepath.Abs(diskPath)
	if err != nil {
		return nil, fmt.Errorf("resolving path %s: %w", diskPath, err)
	}
	absRoot, err := filepath.Abs(rootPath)
	if err != nil {
		return nil, fmt.Errorf("resolving root %s: %w", rootPath, err)
	}

	memFS := filesys.MakeFsInMemory()
	if err := copyDirToMemFS(absRoot, memFS); err != nil {
		return nil, fmt.Errorf("copying manifests to memory: %w", err)
	}

	if len(params) > 0 {
		paramsPath := filepath.Join(absRoot, "base", "params.env")
		if err := mergeParamsEnv(memFS, paramsPath, params); err != nil {
			return nil, fmt.Errorf("merging Kustomize params: %w", err)
		}
	}

	if len(patches) > 0 {
		if err := patchKustomization(memFS, absPath, patches); err != nil {
			return nil, fmt.Errorf("patching kustomization: %w", err)
		}
	}

	return runKrusty(memFS, absPath)
}

func runKrusty(fs filesys.FileSystem, path string) ([]*unstructured.Unstructured, error) {
	opts := krusty.MakeDefaultOptions()
	k := krusty.MakeKustomizer(opts)

	resMap, err := k.Run(fs, path)
	if err != nil {
		return nil, fmt.Errorf("kustomize run failed for %s: %w", path, err)
	}

	objects := make([]*unstructured.Unstructured, 0, resMap.Size())
	for _, res := range resMap.Resources() {
		jsonBytes, err := res.MarshalJSON()
		if err != nil {
			return nil, fmt.Errorf("marshalling resource %s: %w", res.OrgId(), err)
		}
		obj := &unstructured.Unstructured{}
		if err := obj.UnmarshalJSON(jsonBytes); err != nil {
			return nil, fmt.Errorf("unmarshalling resource: %w", err)
		}
		objects = append(objects, obj)
	}
	return objects, nil
}

func copyDirToMemFS(srcRoot string, memFS filesys.FileSystem) error {
	return filepath.WalkDir(srcRoot, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return memFS.MkdirAll(path)
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		data, err := os.ReadFile(path) //nolint:gosec
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}
		return memFS.WriteFile(path, data)
	})
}

// mergeParamsEnv overlays values onto the staged params.env and writes the
// merged entries back. The source file on disk remains untouched.
func mergeParamsEnv(fs filesys.FileSystem, path string, overrides map[string]string) error {
	data, err := fs.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading %s: %w", path, err)
	}

	params := make(map[string]string)
	scanner := bufio.NewScanner(strings.NewReader(string(data)))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if ok {
			params[strings.TrimSpace(key)] = value
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("reading %s: %w", path, err)
	}

	for key, value := range overrides {
		if strings.TrimSpace(value) == "" || strings.ContainsAny(value, "\r\n") {
			return fmt.Errorf("invalid params.env value for key %q", key)
		}
		if _, ok := params[key]; !ok {
			return fmt.Errorf("params.env key %q not found in %s", key, path)
		}
		params[key] = value
	}

	lines := make([]string, 0, len(params))
	for key, value := range params {
		lines = append(lines, key+"="+value)
	}
	if err := fs.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n")); err != nil {
		return fmt.Errorf("writing %s: %w", path, err)
	}
	return nil
}

func patchKustomization(fs filesys.FileSystem, dir string, patches []kustypes.Patch) error {
	kustPath := filepath.Join(dir, "kustomization.yaml")
	data, err := fs.ReadFile(kustPath)
	if err != nil {
		return fmt.Errorf("reading kustomization: %w", err)
	}

	var kust map[string]any
	if err := sigyaml.Unmarshal(data, &kust); err != nil {
		return fmt.Errorf("parsing kustomization: %w", err)
	}

	if len(patches) > 0 {
		patchBytes, err := json.Marshal(patches)
		if err != nil {
			return err
		}
		var patchSlice []any
		if err := json.Unmarshal(patchBytes, &patchSlice); err != nil {
			return err
		}
		existing, _ := kust["patches"].([]any)
		kust["patches"] = append(existing, patchSlice...)
	}

	out, err := sigyaml.Marshal(kust)
	if err != nil {
		return fmt.Errorf("serializing kustomization: %w", err)
	}
	return fs.WriteFile(kustPath, out)
}

// --- CR overrides → kustomize patches ---

func buildServicePatches(deploymentName, containerName string, overrides *dchv1alpha1.ServiceOverrides) []kustypes.Patch {
	if overrides == nil {
		return nil
	}

	var patches []kustypes.Patch

	var patchParts []string

	if overrides.Replicas != nil {
		patchParts = append(patchParts, fmt.Sprintf("spec:\n  replicas: %d", *overrides.Replicas))
	}

	if overrides.ImagePullPolicy != nil {
		patchParts = append(patchParts, fmt.Sprintf(
			"spec:\n  template:\n    spec:\n      containers:\n        - name: %s\n          imagePullPolicy: %s",
			containerName, *overrides.ImagePullPolicy))
	}

	if overrides.Resources != nil {
		resBytes, err := json.Marshal(overrides.Resources)
		if err == nil {
			resYAML, err := sigyaml.JSONToYAML(resBytes)
			if err == nil {
				patchParts = append(patchParts, fmt.Sprintf("spec:\n  template:\n    spec:\n      containers:\n        - name: %s\n          resources:\n%s",
					containerName, indent(string(resYAML), 12)))
			}
		}
	}

	if len(overrides.Env) > 0 {
		envBytes, err := json.Marshal(overrides.Env)
		if err == nil {
			envYAML, err := sigyaml.JSONToYAML(envBytes)
			if err == nil {
				patchParts = append(patchParts, fmt.Sprintf("spec:\n  template:\n    spec:\n      containers:\n        - name: %s\n          env:\n%s",
					containerName, indent(string(envYAML), 12)))
			}
		}
	}

	if len(overrides.EnvFrom) > 0 {
		envFromBytes, err := json.Marshal(overrides.EnvFrom)
		if err == nil {
			envFromYAML, err := sigyaml.JSONToYAML(envFromBytes)
			if err == nil {
				patchParts = append(patchParts, fmt.Sprintf("spec:\n  template:\n    spec:\n      containers:\n        - name: %s\n          envFrom:\n%s",
					containerName, indent(string(envFromYAML), 12)))
			}
		}
	}

	if len(overrides.VolumeMounts) > 0 {
		vmBytes, err := json.Marshal(overrides.VolumeMounts)
		if err == nil {
			vmYAML, err := sigyaml.JSONToYAML(vmBytes)
			if err == nil {
				patchParts = append(patchParts, fmt.Sprintf("spec:\n  template:\n    spec:\n      containers:\n        - name: %s\n          volumeMounts:\n%s",
					containerName, indent(string(vmYAML), 12)))
			}
		}
	}

	if len(overrides.Volumes) > 0 {
		volBytes, err := json.Marshal(overrides.Volumes)
		if err == nil {
			volYAML, err := sigyaml.JSONToYAML(volBytes)
			if err == nil {
				patchParts = append(patchParts, fmt.Sprintf("spec:\n  template:\n    spec:\n      volumes:\n%s",
					indent(string(volYAML), 8)))
			}
		}
	}

	for _, part := range patchParts {
		patches = append(patches, kustypes.Patch{
			Target: &kustypes.Selector{
				ResId: resid.ResId{
					Gvk:  resid.Gvk{Group: "apps", Version: "v1", Kind: kindDeployment},
					Name: deploymentName,
				},
			},
			Patch: fmt.Sprintf("apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: %s\n%s", deploymentName, part),
		})
	}

	return patches
}

func flightServiceResourceName(crName string) string {
	return crName + "-flight"
}

func httpRouteResourceName(crName string) string {
	return crName + "-route"
}

func renderFlightService(resources []*unstructured.Unstructured, crName string) []*unstructured.Unstructured {
	serviceName := flightServiceResourceName(crName)
	for _, obj := range resources {
		if isFlightServiceResource(obj) {
			renameFlightServiceResource(obj, serviceName)
			continue
		}
		if obj.GetKind() == kindHTTPRoute {
			obj.SetName(httpRouteResourceName(crName))
			obj.Object = replaceStringValue(obj.UnstructuredContent(), nameFlightService, serviceName).(map[string]any)
		}
	}
	return resources
}

func isFlightServiceResource(obj *unstructured.Unstructured) bool {
	name := obj.GetName()
	switch obj.GetKind() {
	case kindConfigMap:
		// The shared service-ca-bundle ConfigMap is mounted by the Flight
		// Deployment but is REST-owned, and other REST ConfigMaps must not be
		// renamed either. Use the app label to distinguish the Flight-owned
		// ConfigMap (flight-service-config) from every other ConfigMap.
		return obj.GetLabels()[labelAppName] == nameFlightService
	case kindDeployment, kindService, kindServiceAccount, kindNetworkPolicy:
		return strings.Contains(name, nameFlightService)
	case kindClusterRoleBinding:
		return strings.HasSuffix(name, "flight-auth-delegator")
	default:
		return false
	}
}

func renameFlightServiceResource(obj *unstructured.Unstructured, serviceName string) {
	content := replaceStringValue(obj.UnstructuredContent(), nameFlightService, serviceName).(map[string]any)
	obj.Object = content
	if obj.GetKind() == kindClusterRoleBinding {
		obj.SetName(strings.Replace(obj.GetName(), "flight-auth-delegator", serviceName+"-auth-delegator", 1))
	}
}

func replaceStringValue(value any, old, new string) any {
	switch value := value.(type) {
	case string:
		return strings.ReplaceAll(value, old, new)
	case map[string]any:
		for key, child := range value {
			if key == imageField {
				// Container image references must not be rewritten by the
				// service rename: an image whose repository contains the
				// service name (e.g. example.com/dch-flight-service) would
				// otherwise be corrupted into a nonexistent reference.
				continue
			}
			value[key] = replaceStringValue(child, old, new)
		}
	case []any:
		for i, child := range value {
			value[i] = replaceStringValue(child, old, new)
		}
	}
	return value
}

func setConfigMapFlightServiceAddress(resources []*unstructured.Unstructured, namespace, serviceName string) error {
	var flightSvcName string
	for _, obj := range resources {
		if obj.GetKind() == kindService && strings.HasSuffix(obj.GetName(), serviceName) {
			flightSvcName = obj.GetName()
			break
		}
	}
	if flightSvcName == "" {
		return nil
	}
	fqdn := fmt.Sprintf("%s.%s.svc", flightSvcName, namespace)
	for _, obj := range resources {
		if obj.GetKind() != kindConfigMap {
			continue
		}
		config, data, err := parseConfigMapTOML(obj)
		if err != nil {
			return fmt.Errorf("ConfigMap %q: %w", obj.GetName(), err)
		}
		if config == nil {
			continue
		}
		flightService, ok := config["flight-service"].(map[string]any)
		if !ok || flightService["address"] != nameFlightService {
			continue
		}
		flightService["address"] = fqdn
		if err := setConfigMapTOML(obj, config, data); err != nil {
			return fmt.Errorf("updating ConfigMap %q: %w", obj.GetName(), err)
		}
	}
	return nil
}

func setConfigMapFlightConnectorSettings(resources []*unstructured.Unstructured, flightName string, overrides *dchv1alpha1.ServiceOverrides) error {
	if overrides == nil || len(overrides.Connectors) == 0 {
		return nil
	}

	for _, obj := range resources {
		if obj.GetKind() != kindConfigMap || obj.GetLabels()[labelAppName] != flightName {
			continue
		}
		config, data, err := parseConfigMapTOML(obj)
		if err != nil {
			return fmt.Errorf("parsing flight-service ConfigMap %q: %w", obj.GetName(), err)
		}
		if config == nil {
			continue
		}
		connectors, ok := config["connectors"].(map[string]any)
		if !ok {
			connectors = make(map[string]any)
			config["connectors"] = connectors
		}

		for _, connector := range overrides.Connectors {
			if connector.Name == "" {
				continue
			}
			section, ok := connectors[connector.Name].(map[string]any)
			if !ok {
				section = make(map[string]any)
				connectors[connector.Name] = section
			}
			if err := applyFlightConnectorSettings(section, connector); err != nil {
				return err
			}
		}

		if err := setConfigMapTOML(obj, config, data); err != nil {
			return fmt.Errorf("updating flight-service ConfigMap %q: %w", obj.GetName(), err)
		}
	}
	return nil
}

func applyFlightConnectorSettings(section map[string]any, connector dchv1alpha1.ConnectorConfig) error {
	section["enabled"] = connector.Enabled != nil && *connector.Enabled
	for _, setting := range []struct {
		value *metav1.Duration
		key   string
		field string
	}{
		{connector.ConnectionTimeout, "connection_timeout_secs", "connectionTimeout"},
		{connector.RequestTimeout, "request_timeout_secs", "requestTimeout"},
		{connector.ReadTimeout, "read_timeout_secs", "readTimeout"},
	} {
		if setting.value == nil {
			continue
		}
		duration := setting.value.Duration
		if duration < 0 || duration%time.Second != 0 {
			return fmt.Errorf("connector %s %s must be a positive whole number of seconds", connector.Name, setting.field)
		}
		if duration == 0 && !zeroRequestTimeoutAllowed(connector.Name, setting.field) {
			return fmt.Errorf("connector %s %s must be a positive whole number of seconds; 0s is only supported for requestTimeout on the postgres and sqlite connectors to disable the statement cap", connector.Name, setting.field)
		}
		section[setting.key] = int64(duration / time.Second)
	}
	if connector.MaxBinaryResponseBytes != nil {
		if *connector.MaxBinaryResponseBytes < 0 {
			return fmt.Errorf("connector %s maxBinaryResponseBytes must not be negative", connector.Name)
		}
		section["max_binary_response_bytes"] = *connector.MaxBinaryResponseBytes
	}
	if connector.Name != "uri" {
		return nil
	}
	if connector.AllowedOrigins != nil {
		if err := validateURIAllowedOrigins(connector.AllowedOrigins); err != nil {
			return err
		}
	}
	if connector.AllowedOrigins != nil && connector.AllowAllOrigins != nil && *connector.AllowAllOrigins {
		return fmt.Errorf("connector %s allowAllOrigins and allowedOrigins are mutually exclusive", connector.Name)
	}
	if connector.AllowedOrigins != nil {
		section["allowed_origins"] = connector.AllowedOrigins
	}
	if connector.AllowAllOrigins != nil {
		section["allow_all_origins"] = *connector.AllowAllOrigins
	}
	return nil
}

// zeroRequestTimeoutAllowed reports whether a zero requestTimeout may be
// rendered for this connector. Only the postgres and sqlite connectors treat
// request_timeout_secs = 0 as a disabled statement cap; for the HTTP-based
// connectors a zero duration makes every request time out immediately, so it
// stays rejected there and for the other timeout fields.
func zeroRequestTimeoutAllowed(connectorName, field string) bool {
	return field == "requestTimeout" && (connectorName == "postgres" || connectorName == "sqlite")
}

func validateRestServiceConnectorSettings(overrides *dchv1alpha1.ServiceOverrides) error {
	if overrides == nil {
		return nil
	}
	for _, connector := range overrides.Connectors {
		if connector.AllowedOrigins != nil || connector.AllowAllOrigins != nil {
			return fmt.Errorf(
				"restService connector %s does not support URI destination policy; configure allowedOrigins or allowAllOrigins under flightService",
				connector.Name,
			)
		}
		if connector.ConnectionTimeout != nil || connector.RequestTimeout != nil || connector.ReadTimeout != nil {
			return fmt.Errorf(
				"restService connector %s does not support timeout settings; configure connectionTimeout, requestTimeout, or readTimeout under flightService",
				connector.Name,
			)
		}
	}
	return nil
}

func validateURIAllowedOrigins(origins []string) error {
	for _, raw := range origins {
		parsed, err := url.Parse(raw)
		if err != nil || !parsed.IsAbs() || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Path != "" && parsed.Path != "/") {
			return fmt.Errorf("connector uri allowedOrigins entry %q must be an HTTP(S) origin without credentials, query, fragment, or path", raw)
		}
	}
	return nil
}

// setConfigMapGlobalTenants renders the global connection type tenants into
// every service ConfigMap that declares tenant-ids, replacing the base value.
func setConfigMapGlobalTenants(resources []*unstructured.Unstructured, tenants []string) error {
	for _, obj := range resources {
		if obj.GetKind() != kindConfigMap {
			continue
		}
		config, data, err := parseConfigMapTOML(obj)
		if err != nil {
			return fmt.Errorf("ConfigMap %q: %w", obj.GetName(), err)
		}
		if config == nil {
			continue
		}
		globalConnectionTypes, ok := config["global-connection-types"].(map[string]any)
		if !ok {
			continue
		}
		if _, ok := globalConnectionTypes["tenant-ids"]; !ok {
			continue
		}
		globalConnectionTypes["tenant-ids"] = tenants
		if err := setConfigMapTOML(obj, config, data); err != nil {
			return fmt.Errorf("updating ConfigMap %q: %w", obj.GetName(), err)
		}
	}
	return nil
}

// reconcileTraceEnv reconciles OTLP trace environment variables in deployments,
// removing stale variables and setting current ones. This ensures that clearing
// trace.insecure or trace.certificate from the CR actually removes the env vars
// from the deployment, preventing stale security-sensitive configuration.
func reconcileTraceEnv(resources []*unstructured.Unstructured, trace *dchv1alpha1.Trace, containerNames ...string) bool {
	wanted := make(map[string]bool, len(containerNames))
	for _, name := range containerNames {
		wanted[name] = true
	}

	// Build the desired env var set. desiredVars keeps the deterministic order
	// from traceEnv: iterating it directly (rather than a map, whose iteration
	// order is randomized) keeps the rendered env list stable across
	// reconciles, avoiding pointless deployment spec churn and rolling
	// restarts.
	desiredVars := traceEnv(trace)

	// All OTLP env vars that must be reconciled
	otlpVars := map[string]bool{
		envOTLPEndpoint:    true,
		envOTLPInsecure:    true,
		envOTLPCertificate: true,
	}

	updated := false
	for _, obj := range resources {
		if obj.GetKind() != kindDeployment {
			continue
		}
		containers, found, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
		if !found {
			continue
		}
		changed := false
		for i, c := range containers {
			container, ok := c.(map[string]any)
			if !ok {
				continue
			}
			if name, _ := container["name"].(string); !wanted[name] {
				continue
			}

			env, _ := container["env"].([]any)
			var newEnv []any

			// Remove all OTLP env vars, preserve others
			for _, e := range env {
				existing, ok := e.(map[string]any)
				if !ok {
					newEnv = append(newEnv, e)
					continue
				}
				if n, _ := existing["name"].(string); !otlpVars[n] {
					newEnv = append(newEnv, e)
				}
			}

			// Add back the desired OTLP env vars
			for _, v := range desiredVars {
				newEnv = append(newEnv, map[string]any{"name": v.Name, "value": v.Value})
			}

			if len(newEnv) != len(env) || len(desiredVars) > 0 {
				container["env"] = newEnv
				containers[i] = container
				changed = true
			}
		}
		if changed {
			_ = unstructured.SetNestedSlice(obj.Object, containers, "spec", "template", "spec", "containers")
			updated = true
		}
	}
	return updated
}

// setDeploymentEnv sets the given environment variables on the named
// containers, overwriting any value the base manifest already declares for the
// same name and appending the rest. It reports whether any container matched.
func setDeploymentEnv(resources []*unstructured.Unstructured, vars []corev1.EnvVar, containerNames ...string) bool {
	wanted := make(map[string]bool, len(containerNames))
	for _, name := range containerNames {
		wanted[name] = true
	}

	updated := false
	for _, obj := range resources {
		if obj.GetKind() != kindDeployment {
			continue
		}
		containers, found, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
		if !found {
			continue
		}
		changed := false
		for i, c := range containers {
			container, ok := c.(map[string]any)
			if !ok {
				continue
			}
			if name, _ := container["name"].(string); !wanted[name] {
				continue
			}

			env, _ := container["env"].([]any)
			for _, v := range vars {
				entry := map[string]any{"name": v.Name, "value": v.Value}
				replaced := false
				for j, e := range env {
					existing, ok := e.(map[string]any)
					if !ok {
						continue
					}
					if n, _ := existing["name"].(string); n == v.Name {
						env[j] = entry
						replaced = true
					}
				}
				if !replaced {
					env = append(env, entry)
				}
			}

			container["env"] = env
			containers[i] = container
			changed = true
		}
		if changed {
			_ = unstructured.SetNestedSlice(obj.Object, containers, "spec", "template", "spec", "containers")
			updated = true
		}
	}
	return updated
}

// traceEnv maps spec.trace onto the OTLP exporter environment variables,
// omitting any field the CR leaves unset.
func traceEnv(trace *dchv1alpha1.Trace) []corev1.EnvVar {
	if trace == nil {
		return nil
	}
	var vars []corev1.EnvVar
	if trace.Exporter != "" {
		vars = append(vars, corev1.EnvVar{Name: envOTLPEndpoint, Value: trace.Exporter})
	}
	if trace.Insecure != nil {
		vars = append(vars, corev1.EnvVar{Name: envOTLPInsecure, Value: strconv.FormatBool(*trace.Insecure)})
	}
	if trace.Certificate != "" {
		vars = append(vars, corev1.EnvVar{Name: envOTLPCertificate, Value: trace.Certificate})
	}
	return vars
}

// auditEnv maps spec.audit onto the audit logging environment variables,
// always setting both explicitly: container env takes precedence over
// envFrom, so a ConfigMap cannot turn audit logging or query logging on
// against the CR. A missing audit section means audit logging is on and
// query logging is off (the defaults).
func auditEnv(audit *dchv1alpha1.Audit) []corev1.EnvVar {
	enabled := audit == nil || audit.Enabled == nil || *audit.Enabled
	logQueries := enabled && audit != nil && audit.LogQueries != nil && *audit.LogQueries
	return []corev1.EnvVar{
		{Name: envAuditEnabled, Value: strconv.FormatBool(enabled)},
		{Name: envAuditLogQueries, Value: strconv.FormatBool(logQueries)},
	}
}

// reconcileAuditEnv reconciles the audit logging environment variables in
// deployments, replacing stale values with the desired ones so that
// changing spec.audit actually takes effect in the running containers.
// Both variables are always set explicitly, so envFrom sources cannot
// override the CR (container env takes precedence over envFrom).
func reconcileAuditEnv(resources []*unstructured.Unstructured, audit *dchv1alpha1.Audit, containerNames ...string) bool {
	wanted := make(map[string]bool, len(containerNames))
	for _, name := range containerNames {
		wanted[name] = true
	}

	auditEnvNames := map[string]bool{
		envAuditEnabled:    true,
		envAuditLogQueries: true,
	}

	desiredVars := auditEnv(audit)

	updated := false
	for _, obj := range resources {
		if obj.GetKind() != kindDeployment {
			continue
		}
		containers, found, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
		if !found {
			continue
		}
		changed := false
		for i, c := range containers {
			container, ok := c.(map[string]any)
			if !ok {
				continue
			}
			if name, _ := container["name"].(string); !wanted[name] {
				continue
			}

			env, _ := container["env"].([]any)
			var newEnv []any

			// Remove the audit env vars, preserve others
			for _, e := range env {
				existing, ok := e.(map[string]any)
				if !ok {
					newEnv = append(newEnv, e)
					continue
				}
				if n, _ := existing["name"].(string); !auditEnvNames[n] {
					newEnv = append(newEnv, e)
				}
			}

			// Add back the desired audit env var
			for _, v := range desiredVars {
				newEnv = append(newEnv, map[string]any{resourceNameField: v.Name, envValueField: v.Value})
			}

			if len(newEnv) != len(env) || len(desiredVars) > 0 {
				container["env"] = newEnv
				containers[i] = container
				changed = true
			}
		}
		if changed {
			_ = unstructured.SetNestedSlice(obj.Object, containers, "spec", "template", "spec", "containers")
			updated = true
		}
	}
	return updated
}

// setConfigMapTrustedRestPrincipal writes the REST service account identity
// into the auth section of the platform flight ConfigMaps whose name matches
// flightName. Flight then trusts that principal's forwarded x-remote-user and
// x-request-id headers, linking Flight audit records to the REST request that
// caused them. Registered custom connector Flight services must never receive
// this value: their pods run registrant images, and the REST service never
// presents its service-account token to them (CWE-522).
func setConfigMapTrustedRestPrincipal(resources []*unstructured.Unstructured, namespace, flightName string) error {
	restServiceAccount := findRestServiceAccount(resources)
	if restServiceAccount == "" {
		return nil
	}

	identity := fmt.Sprintf("system:serviceaccount:%s:%s", namespace, restServiceAccount)
	for _, obj := range resources {
		if obj.GetKind() != kindConfigMap || !strings.Contains(obj.GetName(), flightName) {
			continue
		}
		config, data, err := parseConfigMapTOML(obj)
		if err != nil {
			return fmt.Errorf("flight-service ConfigMap %q: %w", obj.GetName(), err)
		}
		if config == nil {
			continue
		}
		auth, ok := config["auth"].(map[string]any)
		if !ok {
			continue
		}
		auth["trusted_rest_principal"] = identity
		if err := setConfigMapTOML(obj, config, data); err != nil {
			return fmt.Errorf("updating flight-service ConfigMap %q: %w", obj.GetName(), err)
		}
	}
	return nil
}

// findRestServiceAccount returns the rendered REST service account name, or an
// empty string when the render does not include it.
func findRestServiceAccount(resources []*unstructured.Unstructured) string {
	for _, obj := range resources {
		if obj.GetKind() == kindServiceAccount && strings.HasSuffix(obj.GetName(), nameRestService+"-sa") {
			return obj.GetName()
		}
	}
	return ""
}

// setConfigMapUnauthenticatedReadiness allows anonymous CheckDataConnection
// DoActions on the custom connector Flight ConfigMaps in the render, so the
// REST service can readiness-check custom connectors without presenting its
// service-account token to a registrant-controlled pod (CWE-522). The base
// NetworkPolicies still restrict which workloads can reach the service.
func setConfigMapUnauthenticatedReadiness(resources []*unstructured.Unstructured) error {
	for _, obj := range resources {
		if obj.GetKind() != kindConfigMap {
			continue
		}
		config, data, err := parseConfigMapTOML(obj)
		if err != nil {
			return fmt.Errorf("flight-service ConfigMap %q: %w", obj.GetName(), err)
		}
		if config == nil {
			continue
		}
		auth, ok := config["auth"].(map[string]any)
		if !ok {
			continue
		}
		auth["allow_unauthenticated_readiness"] = true
		if err := setConfigMapTOML(obj, config, data); err != nil {
			return fmt.Errorf("updating flight-service ConfigMap %q: %w", obj.GetName(), err)
		}
	}
	return nil
}

// allowDiscoveryIngress appends an ingress rule to the rendered NetworkPolicies
// admitting the DataConnectService's default Flight service pods, so their
// connector discovery DoAction calls reach the custom Flight service. The base
// NetworkPolicy admits only the REST service and the gateway. The rule cannot
// live in the base manifest because renameFlightServiceResource rewrites any
// "flight-service" string into the custom instance's own name; the render
// starts from a fresh build on every reconcile, so appending is idempotent.
func allowDiscoveryIngress(resources []*unstructured.Unstructured, namespace, crName string) error {
	for _, obj := range resources {
		if obj.GetKind() != kindNetworkPolicy {
			continue
		}
		ingress, found, err := unstructured.NestedSlice(obj.Object, "spec", "ingress")
		if err != nil {
			return fmt.Errorf("reading NetworkPolicy %q ingress: %w", obj.GetName(), err)
		}
		if !found {
			continue
		}
		rule := map[string]any{
			"from": []any{
				map[string]any{
					"namespaceSelector": map[string]any{
						"matchLabels": map[string]any{
							"kubernetes.io/metadata.name": namespace,
						},
					},
					"podSelector": map[string]any{
						"matchLabels": map[string]any{
							labelAppName: flightServiceResourceName(crName),
						},
					},
				},
			},
			"ports": []any{
				map[string]any{
					"protocol": "TCP",
					"port":     int64(8443),
				},
			},
		}
		ingress = append(ingress, rule)
		if err := unstructured.SetNestedSlice(obj.Object, ingress, "spec", "ingress"); err != nil {
			return fmt.Errorf("updating NetworkPolicy %q ingress: %w", obj.GetName(), err)
		}
	}
	return nil
}

// buildGatewayPatches grafts the CR's Gateway reference onto the main
// HTTPRoute. The patch is marshalled from structured data so the spec's
// Gateway name and namespace can only ever be values, never YAML structure
// (CWE-74); a malformed value surfaces as a kustomize or API server error
// instead of altering the route.
func buildGatewayPatches(gw *dchv1alpha1.Gateway) ([]kustypes.Patch, error) {
	if gw == nil {
		return nil, nil
	}

	patch := map[string]any{
		apiVersionField:  gatewayAPIGroup + "/v1",
		gatewayKindField: kindHTTPRoute,
		"metadata": map[string]any{
			resourceNameField: nameDataConnectHub,
		},
		gatewaySpecField: map[string]any{
			"parentRefs": []any{map[string]any{
				resourceNameField: gw.Name,
				namespaceField:    gw.Namespace,
			}},
		},
	}
	patchYAML, err := sigyaml.Marshal(patch)
	if err != nil {
		return nil, fmt.Errorf("marshalling the gateway HTTPRoute patch: %w", err)
	}

	return []kustypes.Patch{
		{
			Patch: string(patchYAML),
		},
	}, nil
}

// --- Apply resources with SSA and owner references ---

// resourcePriority returns a sort key that ensures infrastructure resources
// (ServiceAccount, ConfigMap, …) are applied before workloads (Deployment).
// On OpenShift the SA's dockercfg pull-secret is generated asynchronously;
// creating the Deployment first produces pods without imagePullSecrets.
func resourcePriority(kind string) int {
	switch kind {
	case kindServiceAccount:
		return 0
	case kindConfigMap, kindSecret, kindService, kindNetworkPolicy,
		kindClusterRole, kindClusterRoleBinding, kindRole, kindRoleBinding:
		return 1
	case kindDeployment, kindStatefulSet, kindDaemonSet, kindJob:
		return 2
	default:
		return 3
	}
}

func (r *DataConnectServiceReconciler) applyResources(
	ctx context.Context,
	cr *dchv1alpha1.DataConnectService,
	namespace string,
	resources []*unstructured.Unstructured,
) error {
	log := logf.FromContext(ctx)

	slices.SortStableFunc(resources, func(a, b *unstructured.Unstructured) int {
		return resourcePriority(a.GetKind()) - resourcePriority(b.GetKind())
	})

	for _, obj := range resources {
		obj.SetNamespace(namespace)

		if obj.GetKind() == kindClusterRoleBinding {
			patchClusterRoleBindingSubjects(obj, namespace)
		}

		labels := obj.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[labelManagedBy] = managedByDCHService
		obj.SetLabels(labels)

		if err := controllerutil.SetControllerReference(cr, obj, r.Scheme); err != nil {
			return fmt.Errorf("setting owner ref on %s %s: %w", obj.GetKind(), obj.GetName(), err)
		}

		desiredHash := specHash(obj)
		ann := obj.GetAnnotations()
		if ann == nil {
			ann = map[string]string{}
		}
		ann[annotationSpecHash] = desiredHash
		obj.SetAnnotations(ann)

		existing := &unstructured.Unstructured{}
		existing.SetGroupVersionKind(obj.GroupVersionKind())
		err := r.Get(ctx, client.ObjectKeyFromObject(obj), existing)

		if apierrors.IsNotFound(err) {
			// Named apply on creation, not a plain POST: everything the
			// controller manages must be owned by the same field manager
			// that later applies. A POST attributes the fields to the
			// implicit client manager ("manager"), whose claim keeps any
			// field the controller later stops applying on the object,
			// because SSA cannot remove a field owned by another manager.
			// For ClusterRoles named apply additionally lets the API
			// server check exact-name escalate for Secret-access roles.
			// SetControllerReference is checked above for every object before this branch.
			// nosemgrep: go-kubernetes-client-no-owner-reference
			//nolint:staticcheck // Named SSA is required for creation-time field ownership.
			createErr := r.Patch(ctx, obj, client.Apply, client.FieldOwner("dc-controller"), client.ForceOwnership)
			if createErr != nil {
				if apierrors.IsAlreadyExists(createErr) {
					continue
				}
				return fmt.Errorf("creating %s %s: %w", obj.GetKind(), obj.GetName(), createErr)
			}
			logResourceChange(log, obj, "created")
			continue
		}
		if err != nil {
			return fmt.Errorf("getting %s %s: %w", obj.GetKind(), obj.GetName(), err)
		}

		existingHash := ""
		if existingAnn := existing.GetAnnotations(); existingAnn != nil {
			existingHash = existingAnn[annotationSpecHash]
		}
		if existingHash == desiredHash {
			if !hasControllerOwner(existing, cr.GetUID()) {
				if err := controllerutil.SetControllerReference(cr, existing, r.Scheme); err == nil {
					if updateErr := r.Update(ctx, existing); updateErr != nil {
						return fmt.Errorf("repairing owner ref on %s %s: %w", obj.GetKind(), obj.GetName(), updateErr)
					}
				}
			}
			continue
		}

		// Spec changed or first reconcile — apply via SSA.
		obj.SetResourceVersion("")
		obj.SetManagedFields(nil)
		if err := r.Patch(ctx, obj, client.Apply, client.FieldOwner("dc-controller"), client.ForceOwnership); err != nil { //nolint:staticcheck // client.Apply is the standard SSA approach for unstructured objects
			return fmt.Errorf("updating %s %s: %w", obj.GetKind(), obj.GetName(), err)
		}
		logResourceChange(log, obj, "updated")
	}
	return nil
}

// logResourceChange logs a resource lifecycle change at debug verbosity,
// naming the custom connector entry when the resource belongs to one so
// custom connector activity stays greppable in the controller log.
func logResourceChange(log logr.Logger, obj *unstructured.Unstructured, action string) {
	if entry := obj.GetLabels()[labelCustomConnector]; entry != "" {
		log.V(1).Info("Custom connector: "+action+" resource", "entry", entry, "kind", obj.GetKind(), "resource", obj.GetName())
		return
	}
	log.V(1).Info(action+" resource", "kind", obj.GetKind(), "name", obj.GetName())
}

func hasControllerOwner(obj *unstructured.Unstructured, uid apimachtypes.UID) bool {
	for _, ref := range obj.GetOwnerReferences() {
		if ref.UID == uid && ref.Controller != nil && *ref.Controller {
			return true
		}
	}
	return false
}

func specHash(obj *unstructured.Unstructured) string {
	content := obj.DeepCopy().UnstructuredContent()
	delete(content, "status")
	if md, ok := content["metadata"].(map[string]any); ok {
		delete(md, "resourceVersion")
		delete(md, "uid")
		delete(md, "creationTimestamp")
		delete(md, "generation")
		delete(md, "managedFields")
		delete(md, "ownerReferences")
		delete(md, "annotations")
	}
	b, _ := json.Marshal(content)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])[:16]
}

// --- Database secret validation ---

func (r *DataConnectServiceReconciler) validateDatabaseSecret(ctx context.Context, namespace string) error {
	secret := &corev1.Secret{}
	key := client.ObjectKey{Name: nameDatabaseConfig, Namespace: namespace}
	if err := r.getSecret(ctx, key, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("secret %q not found in namespace %q — it must contain a secret-config.toml key", nameDatabaseConfig, namespace)
		}
		return fmt.Errorf("reading secret %s: %w", nameDatabaseConfig, err)
	}

	for _, k := range []string{nameSecretConfigTOML} {
		value, ok := secret.Data[k]
		if !ok || strings.TrimSpace(string(value)) == "" {
			return fmt.Errorf("secret %q is missing or has empty required key %q", nameDatabaseConfig, k)
		}
	}
	return nil
}

func patchClusterRoleBindingSubjects(obj *unstructured.Unstructured, namespace string) {
	subjects, found, _ := unstructured.NestedSlice(obj.Object, "subjects")
	if !found {
		return
	}
	for i, s := range subjects {
		sub, ok := s.(map[string]any)
		if !ok {
			continue
		}
		if kind, _ := sub["kind"].(string); kind == kindServiceAccount {
			sub["namespace"] = namespace
			subjects[i] = sub
		}
	}
	_ = unstructured.SetNestedSlice(obj.Object, subjects, "subjects")
}

func setConfigMapAudiences(resources []*unstructured.Unstructured, audiences []string) (bool, error) {
	updated := false
	for _, obj := range resources {
		if obj.GetKind() != kindConfigMap {
			continue
		}
		config, data, err := parseConfigMapTOML(obj)
		if err != nil {
			return false, fmt.Errorf("ConfigMap %q: %w", obj.GetName(), err)
		}
		if config == nil {
			continue
		}
		auth, ok := config["auth"].(map[string]any)
		if !ok {
			continue
		}
		auth["token_review_audiences"] = audiences
		if err := setConfigMapTOML(obj, config, data); err != nil {
			return false, fmt.Errorf("updating ConfigMap %q: %w", obj.GetName(), err)
		}
		updated = true
	}
	return updated, nil
}

func setKubeRbacProxyAudiences(resources []*unstructured.Unstructured, audiences []string) {
	arg := fmt.Sprintf("--auth-token-audiences=%s", strings.Join(audiences, ","))
	for _, obj := range resources {
		if obj.GetKind() != kindDeployment {
			continue
		}
		containers, found, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
		if !found {
			continue
		}
		for i, c := range containers {
			container, ok := c.(map[string]any)
			if !ok {
				continue
			}
			name, _ := container["name"].(string)
			if name != nameKubeRbacProxy {
				continue
			}
			var args []any
			if existing, ok := container["args"].([]any); ok {
				for _, value := range existing {
					arg, ok := value.(string)
					if ok && strings.HasPrefix(arg, "--auth-token-audiences=") {
						continue
					}
					args = append(args, value)
				}
			}
			args = append(args, arg)
			container["args"] = args
			containers[i] = container
		}
		_ = unstructured.SetNestedSlice(obj.Object, containers, "spec", "template", "spec", "containers")
	}
}

func setKubeRbacProxyTLSOpts(
	ctx context.Context,
	resources []*unstructured.Unstructured,
	spec configv1.TLSProfileSpec,
) error {
	minVersion := platformtls.MinVersionFromSpec(ctx, &spec, platformtls.FormatGo)
	cipherSuites := ""
	if spec.MinTLSVersion != configv1.VersionTLS13 {
		cipherSuites = platformtls.CipherSuitesFromSpec(ctx, &spec)
	}
	if minVersion != "VersionTLS13" && cipherSuites != "" {
		cipherNames := strings.Split(cipherSuites, ",")
		if !slices.Contains(cipherNames, "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256") &&
			!slices.Contains(cipherNames, "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256") {
			return fmt.Errorf("cluster TLS profile: kube-rbac-proxy cannot serve HTTP/2 with cipher list %q", cipherSuites)
		}
	}
	for _, obj := range resources {
		if obj.GetKind() != kindDeployment {
			continue
		}
		containers, found, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
		if !found {
			continue
		}
		for i, c := range containers {
			container, ok := c.(map[string]any)
			if !ok || container[resourceNameField] != nameKubeRbacProxy {
				continue
			}
			var args []any
			if existing, ok := container["args"].([]any); ok {
				for index := 0; index < len(existing); index++ {
					arg, _ := existing[index].(string)
					if arg == "--tls-min-version" || arg == "--tls-cipher-suites" {
						index++
						continue
					}
					if strings.HasPrefix(arg, "--tls-min-version=") || strings.HasPrefix(arg, "--tls-cipher-suites=") {
						continue
					}
					args = append(args, existing[index])
				}
			}
			args = append(args, "--tls-min-version="+minVersion)
			if cipherSuites != "" {
				args = append(args, "--tls-cipher-suites="+cipherSuites)
			}
			container["args"] = args
			containers[i] = container
		}
		_ = unstructured.SetNestedSlice(obj.Object, containers, "spec", "template", "spec", "containers")
	}
	return nil
}

// setConfigMapFlightTLSProfile projects the resolved cluster TLS profile into
// every rendered Flight instance ConfigMap so the gRPC listener enforces the
// same minimum version and TLS <= 1.2 cipher suites as the rest of the
// platform. DCH is an adhering component: reconcileManifests resolves the
// profile once and applies it to all serving surfaces regardless of adherence
// policy. Cipher names are converted through the framework to IANA names the
// rustls listener understands, and a profile whose cipher list is entirely
// unusable fails the reconcile instead of silently starting with defaults.
// The Flight service itself fails fast at startup on minima its rustls build
// cannot serve (e.g. Old's TLS 1.0) rather than silently downgrading.
func setConfigMapFlightTLSProfile(ctx context.Context, resources []*unstructured.Unstructured, flightName string, spec configv1.TLSProfileSpec) error {
	minVersion := platformtls.MinVersionFromSpec(ctx, &spec, platformtls.FormatGo)

	var cipherSuites []string
	if spec.MinTLSVersion != configv1.VersionTLS13 {
		scratch := &cryptotls.Config{}
		tlsOption, _ := platformtls.ConfigFromProfile(spec)
		tlsOption(scratch)
		for _, id := range scratch.CipherSuites {
			if name := cryptotls.CipherSuiteName(id); name != "" {
				cipherSuites = append(cipherSuites, name)
			}
		}
		if len(spec.Ciphers) > 0 && len(cipherSuites) == 0 {
			return fmt.Errorf("flight TLS profile has no usable cipher suites for TLS <= 1.2: %v", spec.Ciphers)
		}
	}

	for _, obj := range resources {
		if obj.GetKind() != kindConfigMap || obj.GetLabels()[labelAppName] != flightName {
			continue
		}
		config, data, err := parseConfigMapTOML(obj)
		if err != nil {
			return fmt.Errorf("parsing flight-service ConfigMap %q: %w", obj.GetName(), err)
		}
		if config == nil {
			continue
		}
		tls, ok := config["tls"].(map[string]any)
		if !ok {
			continue
		}
		tls["min_version"] = minVersion
		// TLS 1.3 cipher suites stay runtime-managed by the listener.
		if len(cipherSuites) > 0 {
			tls["ciphers"] = cipherSuites
		} else {
			delete(tls, "ciphers")
		}
		if err := setConfigMapTOML(obj, config, data); err != nil {
			return fmt.Errorf("updating flight-service ConfigMap %q: %w", obj.GetName(), err)
		}
	}
	return nil
}

// annotateDeploymentsWithContentHash computes a combined hash of all
// ConfigMap and Secret data mounted by each Deployment and stamps it
// on the pod template annotation. A change to any mounted resource
// produces a new hash, which triggers a rolling restart.
//
// ConfigMaps are looked up in the rendered resources first (desired
// state); if absent or empty there, the live cluster copy is fetched
// instead (needed for externally-populated ConfigMaps such as those
// using service.beta.openshift.io/inject-cabundle).
// Secrets are always fetched live because they are never part of the
// rendered Kustomize output.
func (r *DataConnectServiceReconciler) annotateDeploymentsWithContentHash(
	ctx context.Context,
	resources []*unstructured.Unstructured,
	namespace string,
) error {
	for _, obj := range resources {
		if obj.GetKind() != kindDeployment {
			continue
		}
		hash, err := r.computeDeploymentContentHash(ctx, resources, namespace, obj)
		if err != nil {
			return fmt.Errorf("computing content hash for deployment %s: %w", obj.GetName(), err)
		}
		if hash == "" {
			continue
		}
		ann, _, _ := unstructured.NestedStringMap(obj.Object, "spec", "template", "metadata", "annotations")
		if ann == nil {
			ann = map[string]string{}
		}
		ann[annotationConfigHash] = hash
		_ = unstructured.SetNestedStringMap(obj.Object, ann, "spec", "template", "metadata", "annotations")
	}
	return nil
}

func (r *DataConnectServiceReconciler) computeDeploymentContentHash(
	ctx context.Context,
	resources []*unstructured.Unstructured,
	namespace string,
	deployment *unstructured.Unstructured,
) (string, error) {
	volumes, found, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "volumes")
	if !found {
		return "", nil
	}

	h := sha256.New()
	hasContent := false

	for _, v := range volumes {
		vol, ok := v.(map[string]any)
		if !ok {
			continue
		}

		if cm, ok := vol["configMap"].(map[string]any); ok {
			name, _ := cm["name"].(string)
			if name == "" {
				continue
			}
			data := findRenderedConfigMapData(resources, name)
			var binaryData map[string][]byte
			if data == nil {
				var liveCM corev1.ConfigMap
				if err := r.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &liveCM); err != nil {
					if apierrors.IsNotFound(err) {
						continue
					}
					return "", err
				}
				data = liveCM.Data
				binaryData = liveCM.BinaryData
			}
			if len(data) > 0 || len(binaryData) > 0 {
				h.Write([]byte("configmap:"))
				h.Write([]byte(name))
				h.Write([]byte{0})
				b, _ := json.Marshal(data)
				h.Write(b)
				bb, _ := json.Marshal(binaryData)
				h.Write(bb)
				hasContent = true
			}
		}

		if sec, ok := vol["secret"].(map[string]any); ok {
			name, _ := sec["secretName"].(string)
			if name == "" {
				continue
			}
			var liveSecret corev1.Secret
			if err := r.getSecret(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &liveSecret); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return "", err
			}
			if len(liveSecret.Data) > 0 {
				b, _ := json.Marshal(liveSecret.Data)
				h.Write([]byte("secret:"))
				h.Write([]byte(name))
				h.Write([]byte{0})
				h.Write(b)
				hasContent = true
			}
		}
	}

	if !hasContent {
		return "", nil
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

func findRenderedConfigMapData(resources []*unstructured.Unstructured, name string) map[string]string {
	for _, obj := range resources {
		if obj.GetKind() == kindConfigMap && obj.GetName() == name {
			data, found, _ := unstructured.NestedStringMap(obj.Object, "data")
			if found && len(data) > 0 {
				return data
			}
			return nil
		}
	}
	return nil
}

func indent(s string, spaces int) string {
	pad := strings.Repeat(" ", spaces)
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	for i, line := range lines {
		if line != "" {
			lines[i] = pad + line
		}
	}
	return strings.Join(lines, "\n")
}
