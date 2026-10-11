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
	"crypto/sha256"
	cryptotls "crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"

	platformtls "github.com/opendatahub-io/odh-platform-utilities/framework/tls"
	configv1 "github.com/openshift/api/config/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	apimachtypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

const (
	resourceNameField = "name"

	// RelatedImageRestService is the env var for the REST image.
	RelatedImageRestService = "RELATED_IMAGE_ODH_DATA_CONNECT_HUB_REST_IMAGE"
	// RelatedImageFlightService is the env var for the Flight image.
	RelatedImageFlightService = "RELATED_IMAGE_ODH_DATA_CONNECT_HUB_FLIGHT_IMAGE"
	// RelatedImageKubeRbacProxy is the env var for the kube-rbac-proxy image.
	RelatedImageKubeRbacProxy = "RELATED_IMAGE_ODH_KUBE_RBAC_PROXY_IMAGE"
)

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

// --- Apply resources with SSA and owner references ---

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
			log.V(1).Info("created resource", "kind", obj.GetKind(), "name", obj.GetName())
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

		obj.SetResourceVersion("")
		obj.SetManagedFields(nil)
		if err := r.Patch(ctx, obj, client.Apply, client.FieldOwner("dc-controller"), client.ForceOwnership); err != nil { //nolint:staticcheck // client.Apply is the standard SSA approach for unstructured objects
			return fmt.Errorf("updating %s %s: %w", obj.GetKind(), obj.GetName(), err)
		}
		log.V(1).Info("updated resource", "kind", obj.GetKind(), "name", obj.GetName())
	}
	return nil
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

// --- Content hash for rolling restarts ---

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
// rendered chart output.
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
