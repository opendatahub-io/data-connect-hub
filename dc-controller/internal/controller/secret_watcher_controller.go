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
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	labelODHDashboard           = "opendatahub.io/dashboard"
	annotationConnectionTypeRef = "opendatahub.io/connection-type-ref"
)

// SecretWatcherReconciler imports ODH connection Secrets discovered by a
// tenant-namespace scan (there is deliberately no Secret informer). It imports those
// annotated opendatahub.io/connection-type-ref to DCH connections
// via the REST API. The credential data is never stored — only a
// credentials_ref pointing to the original Secret. It is a one-shot
// per Secret: once migrated, the dataconnecthub.opendatahub.io/synced
// annotation is set and the Secret is skipped on future reconciles.
type SecretWatcherReconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	RestClient ConnectionMigrationClient
	APIReader  client.Reader
}

const migrationScanInterval = time.Minute

func (r *SecretWatcherReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// Scan lists one tenant namespace at a time. Periodic scans discover later
// legacy connections without list/watch access across the cluster.
func (r *SecretWatcherReconciler) Scan(ctx context.Context, namespace string) error {
	if namespace == "" {
		return fmt.Errorf("migration requires an explicit tenant namespace")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var ns corev1.Namespace
	if err := r.reader().Get(ctx, client.ObjectKey{Name: namespace}, &ns); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !isTenantNamespace(&ns) || !ns.DeletionTimestamp.IsZero() {
		return nil
	}
	var scanErr error
	for cursor := ""; ; {
		var secrets corev1.SecretList
		if err := r.reader().List(ctx, &secrets, client.InNamespace(namespace), client.MatchingLabels{labelODHDashboard: valueTrue}, client.Limit(100), client.Continue(cursor)); err != nil {
			return err
		}
		for i := range secrets.Items {
			secret := &secrets.Items[i]
			if secret.Annotations[annotationDCHSynced] == valueSyncedTrue || secret.Annotations[annotationConnectionTypeRef] == "" {
				continue
			}
			result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(secret)})
			if err != nil {
				scanErr = errors.Join(scanErr, err)
			} else if result.RequeueAfter > 0 {
				scanErr = errors.Join(scanErr, ErrServiceUnavailable)
			}
		}
		cursor = secrets.Continue
		if cursor == "" {
			return scanErr
		}
	}
}

func (r *SecretWatcherReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	var ns corev1.Namespace
	if err := r.reader().Get(ctx, client.ObjectKey{Name: req.Namespace}, &ns); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !isTenantNamespace(&ns) || !ns.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	var secret corev1.Secret
	if err := r.reader().Get(ctx, req.NamespacedName, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if secret.Labels[labelODHDashboard] != valueTrue || !secret.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	deleting, err := dataConnectServiceDeleting(ctx, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}
	if deleting {
		return ctrl.Result{}, nil
	}

	if secret.Annotations[annotationDCHSynced] == valueSyncedTrue {
		return ctrl.Result{}, nil
	}

	typeRef := secret.Annotations[annotationConnectionTypeRef]
	if typeRef == "" {
		log.Info("Secret has no connection-type-ref annotation, skipping",
			"name", secret.Name, "namespace", secret.Namespace)
		return ctrl.Result{}, nil
	}

	typeID, err := r.resolveConnectionTypeID(ctx, secret.Namespace, typeRef)
	if err != nil {
		if errors.Is(err, ErrServiceUnavailable) {
			log.Info("REST service unavailable, requeuing", "name", secret.Name)
			return ctrl.Result{RequeueAfter: requeueOnMigrationServiceUnavailable}, nil
		}
		if errors.Is(err, ErrNotFound) {
			log.Info("connection type not yet migrated, requeuing",
				"name", secret.Name, "typeRef", typeRef)
			return ctrl.Result{RequeueAfter: requeueOnMigrationServiceUnavailable}, nil
		}
		log.Error(err, "failed to resolve connection type", "typeRef", typeRef)
		return ctrl.Result{}, err
	}

	displayName := secret.Annotations[annotationDisplayName]
	if displayName == "" {
		displayName = secret.Name
	}

	conn := Connection{
		Name:                 displayName,
		DataConnectionTypeID: typeID,
		Format:               "tabular",
		CredentialsRef:       &CredentialsRef{Secret: secret.Name},
		Properties:           map[string]string{},
	}
	if desc := secret.Annotations[annotationDescription]; desc != "" {
		conn.Description = &desc
	}

	log.Info("migrating ODH connection", "name", conn.Name, "secretRef", secret.Name, "namespace", secret.Namespace)

	if err := r.RestClient.CreateConnection(ctx, secret.Namespace, conn); err != nil {
		if errors.Is(err, ErrConflict) {
			log.Info("connection already exists, marking synced", "name", conn.Name)
			return r.markSynced(ctx, &secret)
		}
		if errors.Is(err, ErrServiceUnavailable) {
			log.Info("REST service unavailable, requeuing", "name", conn.Name)
			return ctrl.Result{RequeueAfter: requeueOnMigrationServiceUnavailable}, nil
		}
		log.Error(err, "failed to create connection", "name", conn.Name)
		return ctrl.Result{}, err
	}

	log.Info("connection migrated", "name", conn.Name)
	return r.markSynced(ctx, &secret)
}

func (r *SecretWatcherReconciler) resolveConnectionTypeID(ctx context.Context, namespace, typeRef string) (string, error) {
	types, err := r.RestClient.ListConnectionTypes(ctx, namespace)
	if err != nil {
		return "", err
	}

	for _, t := range types {
		if t.Resource.Name == typeRef {
			return t.Metadata.ID, nil
		}
	}

	if alias, ok := builtinProviderAliases[typeRef]; ok {
		for _, t := range types {
			if t.Resource.Provider == alias {
				return t.Metadata.ID, nil
			}
		}
	}

	return "", fmt.Errorf("%w: connection type %q not found", ErrNotFound, typeRef)
}

func (r *SecretWatcherReconciler) markSynced(ctx context.Context, secret *corev1.Secret) (ctrl.Result, error) {
	patch := client.MergeFromWithOptions(secret.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if secret.Annotations == nil {
		secret.Annotations = make(map[string]string)
	}
	secret.Annotations[annotationDCHSynced] = valueSyncedTrue
	if err := r.Patch(ctx, secret, patch); err != nil {
		logf.FromContext(ctx).Error(err, "failed to set synced annotation", "name", secret.Name)
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}
