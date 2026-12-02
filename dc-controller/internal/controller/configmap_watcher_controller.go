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
	"encoding/json"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

const (
	labelODHConnectionType = "opendatahub.io/connection-type"
	annotationDisplayName  = "openshift.io/display-name"
	annotationDescription  = "openshift.io/description"
	annotationDCHSynced    = "dataconnecthub.opendatahub.io/synced"
	valueSyncedTrue        = "true"

	requeueOnMigrationServiceUnavailable = 30 * time.Second

	// Names of the connection-type ConfigMaps shipped by ODH Dashboard.
	cmNameS3    = "s3"
	cmNameOCIv1 = "oci-v1"
	cmNameURIv1 = "uri-v1"
)

// ConfigMapWatcherReconciler watches ODH connection-type ConfigMaps
// (labelled opendatahub.io/connection-type: "true") and promotes them
// to DCH connection types via the REST API. On each reconcile it
// attempts to create the connection type; if it already exists (409)
// the ConfigMap is marked synced and skipped on future reconciles.
type ConfigMapWatcherReconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	RestClient ConnectionTypeClient
}

// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;update;patch

func (r *ConfigMapWatcherReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	capabilityCleanupFence.RLock()
	defer capabilityCleanupFence.RUnlock()
	log := logf.FromContext(ctx)

	var cm corev1.ConfigMap
	if err := r.Get(ctx, req.NamespacedName, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	deleting, err := dataConnectServiceDeleting(ctx, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}
	if deleting {
		return ctrl.Result{}, nil
	}

	alreadySynced := cm.Annotations[annotationDCHSynced] == valueSyncedTrue

	if _, isAlias := builtinProviderAliases[cm.Name]; isAlias {
		if alreadySynced {
			return ctrl.Result{}, nil
		}
		log.Info("skipping import, built-in connection type covers this provider", "name", cm.Name)
		return r.markSynced(ctx, &cm)
	}

	fieldsJSON, ok := cm.Data["fields"]
	if !ok {
		log.Info("ConfigMap has no data.fields key, skipping", "name", cm.Name, "namespace", cm.Namespace)
		return ctrl.Result{}, nil
	}

	ct, err := configMapToConnectionType(&cm, fieldsJSON)
	if err != nil {
		log.Error(err, "failed to parse ConfigMap fields", "name", cm.Name)
		return ctrl.Result{}, nil
	}

	if !alreadySynced {
		log.Info("promoting ODH connection type", "name", ct.Name, "provider", ct.Provider, "namespace", cm.Namespace)
	}

	if err := r.RestClient.CreateConnectionType(ctx, cm.Namespace, ct); err != nil {
		if errors.Is(err, ErrConflict) {
			if !alreadySynced {
				log.Info("connection type already exists, marking synced", "name", ct.Name)
				return r.markSynced(ctx, &cm)
			}
			return ctrl.Result{}, nil
		}
		if errors.Is(err, ErrServiceUnavailable) {
			log.Info("REST service unavailable, requeuing", "name", ct.Name)
			return ctrl.Result{RequeueAfter: requeueOnMigrationServiceUnavailable}, nil
		}
		log.Error(err, "failed to create connection type", "name", ct.Name)
		return ctrl.Result{}, nil
	}

	if alreadySynced {
		log.Info("connection type re-created after database reset", "name", ct.Name)
	} else {
		log.Info("connection type promoted", "name", ct.Name)
	}
	return r.markSynced(ctx, &cm)
}

func (r *ConfigMapWatcherReconciler) markSynced(ctx context.Context, cm *corev1.ConfigMap) (ctrl.Result, error) {
	patch := client.MergeFrom(cm.DeepCopy())
	if cm.Annotations == nil {
		cm.Annotations = make(map[string]string)
	}
	cm.Annotations[annotationDCHSynced] = valueSyncedTrue
	if err := r.Patch(ctx, cm, patch); err != nil {
		logf.FromContext(ctx).Error(err, "failed to set synced annotation", "name", cm.Name)
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// ODH Dashboard field types that need special handling on import.
const (
	// odhFieldTypeHidden is a masked input (e.g. AWS_SECRET_ACCESS_KEY in s3).
	odhFieldTypeHidden = "hidden"
	// odhFieldTypeFile is an uploaded file (e.g. .dockerconfigjson in oci-v1)
	// whose content may embed credentials.
	odhFieldTypeFile = "file"
	// odhFieldTypeDropdown is a select list; properties.items holds the options.
	odhFieldTypeDropdown = "dropdown"
	// odhFieldTypeSection is a form heading with no envVar; it carries no value.
	odhFieldTypeSection = "section"

	odhDropdownVariantMulti = "multi"

	fieldTypeString = "string"
	fieldTypeEnum   = "enum"
)

// odhField represents a single field entry in an ODH connection-type ConfigMap's data.fields JSON.
type odhField struct {
	Type        string             `json:"type"`
	Name        string             `json:"name"`
	Description string             `json:"description"`
	EnvVar      string             `json:"envVar"`
	Required    bool               `json:"required"`
	Properties  odhFieldProperties `json:"properties"`
}

// odhFieldProperties holds the subset of ODH field properties that DCH maps.
type odhFieldProperties struct {
	HelperText string            `json:"helperText"`
	Variant    string            `json:"variant"`
	Items      []odhDropdownItem `json:"items"`
}

// odhDropdownItem is a single option of an ODH dropdown field.
type odhDropdownItem struct {
	Label string `json:"label"`
	Value string `json:"value"`
}

// builtinProviderAliases maps the ODH Dashboard connection-type ConfigMap
// names (key) to the provider of the DCH built-in connection type that
// replaces them (value). The ConfigMap watcher skips importing these and the
// Secret watcher resolves them to the built-in type by matching on provider.
var builtinProviderAliases = map[string]string{
	cmNameS3:    "s3",
	cmNameOCIv1: "oci",
	cmNameURIv1: "uri",
}

func configMapToConnectionType(cm *corev1.ConfigMap, fieldsJSON string) (ConnectionType, error) {
	var odhFields []odhField
	if err := json.Unmarshal([]byte(fieldsJSON), &odhFields); err != nil {
		return ConnectionType{}, err
	}

	fields := make([]Field, 0, len(odhFields))
	for _, of := range odhFields {
		if of.Type == odhFieldTypeSection || of.EnvVar == "" {
			continue
		}
		fields = append(fields, odhFieldToField(of))
	}

	ct := ConnectionType{
		Name:              cm.Name,
		Provider:          cm.Name,
		CredentialsFields: fields,
	}

	if desc, ok := cm.Annotations[annotationDescription]; ok {
		ct.Description = &desc
	}

	return ct, nil
}

// odhFieldToField maps an ODH Dashboard field to a DCH credentials field.
// Dropdowns become enums; Dashboard stores the selection as a JSON array
// string for both variants, so "multi" only sets Multiple. A dropdown with
// no usable items falls back to a plain string field.
func odhFieldToField(of odhField) Field {
	f := Field{
		Name:      of.EnvVar,
		Label:     of.Name,
		Required:  of.Required,
		Type:      fieldTypeString,
		Sensitive: of.Type == odhFieldTypeHidden || of.Type == odhFieldTypeFile,
	}

	desc := of.Description
	if desc == "" {
		desc = of.Properties.HelperText
	}
	if desc != "" {
		f.Description = &desc
	}

	if of.Type == odhFieldTypeDropdown {
		for _, item := range of.Properties.Items {
			if item.Value == "" {
				continue
			}
			label := item.Label
			if label == "" {
				label = item.Value
			}
			f.EnumValues = append(f.EnumValues, EnumValue{Value: item.Value, Label: label})
		}
		if len(f.EnumValues) > 0 {
			f.Type = fieldTypeEnum
			f.Multiple = of.Properties.Variant == odhDropdownVariantMulti
		}
	}

	return f
}

// SetupWithManager sets up the controller with the Manager.
func (r *ConfigMapWatcherReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.ConfigMap{}, builder.WithPredicates(
			predicate.NewPredicateFuncs(func(obj client.Object) bool {
				return obj.GetLabels()[labelODHConnectionType] == valueSyncedTrue
			}),
		)).
		Named("configmapwatcher").
		Complete(r)
}
