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
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

const (
	applicationClaimName      = "dch-application-owner"
	applicationOwnerUID       = "dataconnecthub.opendatahub.io/owner-uid"
	applicationOwnerName      = "dataconnecthub.opendatahub.io/owner-name"
	applicationOwnerNamespace = "dataconnecthub.opendatahub.io/owner-namespace"
)

type applicationSelection struct {
	Namespace string
	Service   *dchv1alpha1.DataConnectService
}

// selectDataConnectService is shared by provisioning, finalization and REST
// discovery. An existing REST workload owner wins, including while terminating:
// an upgrade or a second CR must never switch the owner of shared resources.
// Otherwise an existing finalizer identifies an incumbent during upgrades.
// Creation time (with a namespace/name tie-break) makes initial selection
// independent of informer/list order. An atomic cluster-scoped claim reserves
// the selected instance before provisioning, even across concurrent reconciles.
func selectDataConnectService(ctx context.Context, reader client.Reader) (applicationSelection, error) {
	namespace, err := platformApplicationNamespace(ctx, reader)
	if err != nil {
		return applicationSelection{}, err
	}
	selection := applicationSelection{Namespace: namespace}
	var services dchv1alpha1.DataConnectServiceList
	if err := reader.List(ctx, &services); err != nil {
		return selection, fmt.Errorf("listing DataConnectService instances: %w", err)
	}
	var claim rbacv1.ClusterRole
	if err := reader.Get(ctx, client.ObjectKey{Name: applicationClaimName}, &claim); err == nil {
		for i := range services.Items {
			service := &services.Items[i]
			if claim.Annotations[applicationOwnerUID] == string(service.UID) &&
				claim.Annotations[applicationOwnerName] == service.Name &&
				claim.Annotations[applicationOwnerNamespace] == service.Namespace {
				selection.Service = service
				return selection, nil
			}
		}
		return selection, fmt.Errorf("singleton claim %s has no matching DataConnectService; finish cleaning up its previous instance before removing the stale claim", applicationClaimName)
	} else if !apierrors.IsNotFound(err) {
		return selection, fmt.Errorf("reading singleton claim: %w", err)
	}
	if len(services.Items) == 0 {
		return selection, nil
	}
	slices.SortFunc(services.Items, func(a, b dchv1alpha1.DataConnectService) int {
		if a.CreationTimestamp.Before(&b.CreationTimestamp) {
			return -1
		}
		if b.CreationTimestamp.Before(&a.CreationTimestamp) {
			return 1
		}
		return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	})

	var deployments appsv1.DeploymentList
	if err := reader.List(ctx, &deployments, client.MatchingLabels{labelManagedBy: managedByDCHService}); err != nil {
		return selection, fmt.Errorf("listing managed deployments for singleton ownership: %w", err)
	}
	for i := range services.Items {
		service := &services.Items[i]
		for j := range deployments.Items {
			deployment := &deployments.Items[j]
			owner := metav1.GetControllerOf(deployment)
			if deployment.Name == "dch-"+nameRestService && deployment.Namespace == service.Namespace &&
				owner != nil && owner.UID == service.UID {
				selection.Service = service
				return selection, nil
			}
		}
	}
	for _, reservedOnly := range []bool{true, false} {
		for i := range services.Items {
			service := &services.Items[i]
			reserved := controllerutil.ContainsFinalizer(service, finalizerName)
			if namespace != "" && service.Namespace != namespace {
				continue
			}
			if (!service.DeletionTimestamp.IsZero() && !reserved) || (reservedOnly && !reserved) {
				continue
			}
			selection.Service = service
			return selection, nil
		}
	}
	return selection, nil
}

// The claim is an empty ClusterRole, never bound to an identity and granting no
// permissions. A namespaced CR cannot own a cluster-scoped object, so its UID is
// recorded explicitly and its finalizer releases the claim after cleanup.
func (r *DataConnectServiceReconciler) claimApplication(ctx context.Context, cr *dchv1alpha1.DataConnectService) (bool, error) {
	claim := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{
		Name:   applicationClaimName,
		Labels: map[string]string{labelManagedBy: managedByDCHService},
		Annotations: map[string]string{
			applicationOwnerUID:       string(cr.UID),
			applicationOwnerName:      cr.Name,
			applicationOwnerNamespace: cr.Namespace,
		},
	}}
	// A namespaced DCS cannot own this cluster-scoped claim; UID-guarded
	// finalizer cleanup releases it instead (covered by TestApplicationClaim).
	// nosemgrep: go-kubernetes-client-no-owner-reference
	if err := r.Create(ctx, claim); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return false, fmt.Errorf("reserving DataConnectService singleton: %w", err)
		}
		reader := r.APIReader
		if reader == nil {
			reader = r.Client
		}
		if err := reader.Get(ctx, client.ObjectKeyFromObject(claim), claim); err != nil {
			return false, err
		}
		return claim.Annotations[applicationOwnerUID] == string(cr.UID), nil
	}
	return true, nil
}

func (r *DataConnectServiceReconciler) releaseApplicationClaim(ctx context.Context, cr *dchv1alpha1.DataConnectService) error {
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	var claim rbacv1.ClusterRole
	if err := reader.Get(ctx, client.ObjectKey{Name: applicationClaimName}, &claim); err != nil {
		return client.IgnoreNotFound(err)
	}
	if claim.Annotations[applicationOwnerUID] != string(cr.UID) {
		return nil
	}
	uid, version := claim.UID, claim.ResourceVersion
	return client.IgnoreNotFound(r.Delete(ctx, &claim, &client.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version},
	}))
}

// The Data module already creates this ConfigMap in the DSC-selected operand
// namespace. Only the module-owned ConfigMap establishes platform placement;
// arbitrary standalone configuration must not restrict other namespaces.
// Multiple module-owned configurations are ambiguous: fail closed rather than
// silently picking one. No platform namespace is hardcoded.
func platformApplicationNamespace(ctx context.Context, reader client.Reader) (string, error) {
	var configs corev1.ConfigMapList
	if err := reader.List(ctx, &configs); err != nil {
		return "", fmt.Errorf("listing platform application configuration: %w", err)
	}
	namespace := ""
	for i := range configs.Items {
		cm := &configs.Items[i]
		if !isPlatformManagedConfig(cm) {
			continue
		}
		if namespace != "" && namespace != cm.Namespace {
			return "", fmt.Errorf("multiple platform-managed DCH configuration namespaces: %s and %s", namespace, cm.Namespace)
		}
		namespace = cm.Namespace
	}
	return namespace, nil
}

func isPlatformManagedConfig(obj client.Object) bool {
	owner := metav1.GetControllerOf(obj)
	return obj.GetName() == platformConfigName && owner != nil && owner.Kind == "FeastOperator" &&
		owner.APIVersion == "components.platform.opendatahub.io/v1alpha1"
}
