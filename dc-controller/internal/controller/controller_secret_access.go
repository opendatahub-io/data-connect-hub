package controller

import (
	"context"
	"fmt"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	migrationRoleName          = "dch-controller-migration"
	infrastructureRoleName     = "dch-controller-infrastructure-secret-reader"
	secretGetVerb              = "get"
	controllerAccessFieldOwner = "dc-controller-secret-access"
)

func migrationSecretVerbs() []string {
	return []string{secretGetVerb, "list", "patch"}
}

// controllerSecretAccess creates namespace-local grants, never a cluster-wide
// Secret binding. Reader must bypass the manager cache.
type controllerSecretAccess struct {
	Client         client.Client
	Reader         client.Reader
	Namespace      string
	ServiceAccount string
}

// Named delegation bootstraps only the Roles this controller manages. Ordinary
// create authorization cannot be restricted by resourceNames.
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles,resourceNames=dch-controller-migration;dch-controller-infrastructure-secret-reader,verbs=update;patch;delete;bind;escalate
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=rolebindings,resourceNames=dch-controller-migration;dch-controller-infrastructure-secret-reader,verbs=update;patch;delete

func (a controllerSecretAccess) ensure(ctx context.Context, namespace, name string, verbs []string) error {
	if namespace == "" || a.Namespace == "" || a.ServiceAccount == "" {
		return fmt.Errorf("controller Secret access requires namespace and ServiceAccount identity")
	}
	role := &rbacv1.Role{
		TypeMeta:   metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: kindRole},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: map[string]string{labelManagedBy: managedByDCHService}},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: verbs}},
	}
	binding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: map[string]string{labelManagedBy: managedByDCHService}},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: kindRole, Name: name},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: a.ServiceAccount, Namespace: a.Namespace}},
	}
	// Check both names before granting anything: an administrator's existing
	// binding must not acquire permissions as a side effect of Role creation.
	for _, desired := range []client.Object{role, binding} {
		current := desired.DeepCopyObject().(client.Object)
		if err := a.Reader.Get(ctx, client.ObjectKeyFromObject(desired), current); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if current.GetLabels()[labelManagedBy] != managedByDCHService {
			return fmt.Errorf("unmanaged %T %s/%s conflicts with controller Secret access", desired, namespace, name)
		}
		if !current.GetDeletionTimestamp().IsZero() {
			return fmt.Errorf("controller Secret access %s/%s is still terminating", namespace, name)
		}
	}
	for _, obj := range []client.Object{role, binding} {
		current := obj.DeepCopyObject().(client.Object)
		err := a.Reader.Get(ctx, client.ObjectKeyFromObject(obj), current)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if apierrors.IsNotFound(err) {
			var createErr error
			if _, isRole := obj.(*rbacv1.Role); isRole {
				// A collection POST has no request name, so named escalate cannot
				// authorize it. Apply targets /roles/<name>, allowing exact-name
				// delegation without unscoped escalation. Do not force conflicts.
				createErr = a.Client.Patch(ctx, obj, client.Apply, client.FieldOwner(controllerAccessFieldOwner)) //nolint:staticcheck // Named SSA is required for name-restricted escalation on creation.
			} else {
				// Tenant grants cannot be owned by a DCS in another namespace;
				// managed labels and capability/application finalizers clean them up.
				// nosemgrep: go-kubernetes-client-no-owner-reference
				createErr = a.Client.Create(ctx, obj)
			}
			if createErr != nil {
				return fmt.Errorf("creating controller Secret access %s/%s: %w", namespace, name, createErr)
			}
			continue
		}
		if err == nil {
			if current.GetLabels()[labelManagedBy] != managedByDCHService {
				return fmt.Errorf("unmanaged %T %s/%s conflicts with controller Secret access", obj, namespace, name)
			}
			if !current.GetDeletionTimestamp().IsZero() {
				return fmt.Errorf("controller Secret access %s/%s is still terminating", namespace, name)
			}
		}
		// Update the object we read so resourceVersion/UID protect against
		// concurrent replacement, preserving unrelated labels and annotations.
		switch existing := current.(type) {
		case *rbacv1.Role:
			if reflect.DeepEqual(existing.Rules, role.Rules) {
				continue
			}
			existing.Rules = role.Rules
		case *rbacv1.RoleBinding:
			if existing.RoleRef == binding.RoleRef && reflect.DeepEqual(existing.Subjects, binding.Subjects) {
				continue
			}
			existing.RoleRef, existing.Subjects = binding.RoleRef, binding.Subjects
		}
		if err := a.Client.Update(ctx, current); err != nil {
			if isRoleRefChange(err) {
				uid, version := current.GetUID(), current.GetResourceVersion()
				if deleteErr := a.Client.Delete(ctx, current, &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version}}); deleteErr != nil {
					return deleteErr
				}
			}
			return fmt.Errorf("applying controller Secret access %s/%s: %w", namespace, name, err)
		}
	}
	return nil
}

func (a controllerSecretAccess) remove(ctx context.Context, namespace, name string) error {
	for _, obj := range []client.Object{
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}},
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}},
	} {
		if err := a.Reader.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if obj.GetLabels()[labelManagedBy] != managedByDCHService {
			continue
		}
		uid, version := obj.GetUID(), obj.GetResourceVersion()
		if err := a.Client.Delete(ctx, obj, &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version}}); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// managedSecretAccessNamespaces uses RBAC metadata for cleanup discovery; it
// never needs to list Secrets outside namespaces where access was provisioned.
func managedSecretAccessNamespaces(ctx context.Context, reader client.Reader, name string) (map[string]bool, error) {
	namespaces, err := managedSecretBindingNamespaces(ctx, reader, name)
	if err != nil {
		return nil, err
	}
	var roles rbacv1.RoleList
	if err := reader.List(ctx, &roles, client.MatchingLabels{labelManagedBy: managedByDCHService}); err != nil {
		return nil, err
	}
	for _, role := range roles.Items {
		if role.Name == name {
			namespaces[role.Namespace] = true
		}
	}
	return namespaces, nil
}

func managedSecretBindingNamespaces(ctx context.Context, reader client.Reader, name string) (map[string]bool, error) {
	namespaces := map[string]bool{}
	var bindings rbacv1.RoleBindingList
	if err := reader.List(ctx, &bindings, client.MatchingLabels{labelManagedBy: managedByDCHService}); err != nil {
		return nil, err
	}
	for _, binding := range bindings.Items {
		if binding.Name == name {
			namespaces[binding.Namespace] = true
		}
	}
	return namespaces, nil
}

func (r *DataConnectServiceReconciler) directReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *DataConnectServiceReconciler) secretAccess() controllerSecretAccess {
	return controllerSecretAccess{Client: r.Client, Reader: r.directReader(), Namespace: r.ControllerNamespace, ServiceAccount: r.ControllerServiceAccount}
}

// Infrastructure reads are independent of tenant opt-in. Only the selected DCS
// namespace receives this read-only grant, after placement/ownership validation.
func (r *DataConnectServiceReconciler) ensureInfrastructureSecretAccess(ctx context.Context, namespace string) error {
	return r.secretAccess().ensure(ctx, namespace, infrastructureRoleName, []string{secretGetVerb})
}

func (r *DataConnectServiceReconciler) deleteControllerSecretAccess(ctx context.Context, name string) error {
	namespaces, err := managedSecretAccessNamespaces(ctx, r.directReader(), name)
	if err != nil {
		return err
	}
	for namespace := range namespaces {
		if err := r.secretAccess().remove(ctx, namespace, name); err != nil {
			return err
		}
	}
	remaining, err := managedSecretAccessNamespaces(ctx, r.directReader(), name)
	if err != nil {
		return err
	}
	if len(remaining) != 0 {
		return fmt.Errorf("waiting for controller Secret access %s cleanup", name)
	}
	return nil
}

// The typed helper keeps Secret reads on the uncached reader even in tests that
// instantiate a reconciler without a controller-runtime manager.
func (r *DataConnectServiceReconciler) getSecret(ctx context.Context, key client.ObjectKey, secret *corev1.Secret) error {
	return r.directReader().Get(ctx, key, secret)
}
