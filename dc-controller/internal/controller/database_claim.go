package controller

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"strconv"
	"strings"

	"github.com/pelletier/go-toml/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

const (
	databaseClaimPrefix              = "dch-"
	reasonDatabaseClaimError         = "DatabaseClaimError"
	reasonDatabaseClaimPending       = "DatabaseClaimPending"
	reasonDatabaseServicePending     = "DatabaseServicePending"
	reasonDatabaseServiceUnavailable = "DatabaseServiceUnavailable"
	sslModeVerifyCA                  = "verify-ca"
	sslModeVerifyFull                = "verify-full"
	dbFieldHost                      = "host"
	dbFieldPort                      = "port"
	dbFieldUser                      = "user"
	dbFieldPassword                  = "password"
	dbFieldName                      = "dbname"
	dbFieldSSLMode                   = "sslmode"
	dbStatusField                    = "status"
	dbConditionTypeField             = "type"
	reasonDatabaseSecretConflict     = "DatabaseSecretConflict"
)

var (
	databaseClaimGVK   = schema.GroupVersionKind{Group: "infrastructure.opendatahub.io", Version: dchv1alpha1.SchemeGroupVersion.Version, Kind: "DatabaseClaim"}
	databaseServiceGVK = schema.GroupVersionKind{Group: "services.platform.opendatahub.io", Version: dchv1alpha1.SchemeGroupVersion.Version, Kind: "DatabaseService"}
)

func databaseClaimFor(cr *dchv1alpha1.DataConnectService) *unstructured.Unstructured {
	claim := &unstructured.Unstructured{}
	claim.SetGroupVersionKind(databaseClaimGVK)
	claim.SetName(databaseClaimPrefix + string(cr.UID))
	claim.SetNamespace(cr.Namespace)
	// Each application gets its own database. Retain data on claim deletion;
	// never hand a new application UID an old application's tables implicitly.
	claim.Object["spec"] = map[string]any{
		"database":       "dch_" + strings.ReplaceAll(string(cr.UID), "-", "_"),
		"access":         "ReadWrite",
		"deletionPolicy": "Retain",
	}
	return claim
}

func claimProvisioned(claim *unstructured.Unstructured) bool {
	observed, _, _ := unstructured.NestedInt64(claim.Object, dbStatusField, "observedGeneration")
	if observed > 0 && observed < claim.GetGeneration() {
		return false
	}
	conditions, _, _ := unstructured.NestedSlice(claim.Object, dbStatusField, "conditions")
	for _, item := range conditions {
		condition, ok := item.(map[string]any)
		if ok && condition[dbConditionTypeField] == "Provisioned" {
			return condition[dbStatusField] == "True"
		}
	}
	return false
}

func (r *DataConnectServiceReconciler) prepareDatabaseSecret(ctx context.Context, cr *dchv1alpha1.DataConnectService) (string, error) {
	if cr.Spec.CreateDatabaseClaim {
		return r.reconcileDatabaseClaim(ctx, cr)
	}
	// Older CRDs might permit turning the flag off. Never treat a previously
	// derived Secret as an administrator-provided credential in that case.
	secret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: nameDatabaseConfig, Namespace: cr.Namespace}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil // The usual missing-Secret validation handles this.
		}
		return reasonDatabaseClaimError, fmt.Errorf("reading DCH database Secret: %w", err)
	}
	if metav1.IsControlledBy(secret, cr) {
		return reasonDatabaseSecretConflict, fmt.Errorf("managed database Secret cannot be used without createDatabaseClaim")
	}
	return "", nil
}

func (r *DataConnectServiceReconciler) updateDatabaseClaimFailure(
	ctx context.Context, req ctrl.Request, config *platformConfig, reason string, cause error,
) (ctrl.Result, error) {
	pending := reason == reasonDatabaseClaimPending || reason == reasonDatabaseServicePending
	phase := "Error"
	degraded := metav1.ConditionTrue
	if pending {
		phase = "Progressing"
		degraded = metav1.ConditionFalse
	}
	return r.updateStatus(ctx, req, config, phase, func(cr *dchv1alpha1.DataConnectService) {
		r.setCondition(cr, conditionTypeDegraded, degraded, reason, cause.Error())
		r.setCondition(cr, conditionTypeReady, metav1.ConditionFalse, reason, cause.Error())
		r.setCondition(cr, conditionTypeProvisioningSucceeded, metav1.ConditionFalse, reason, cause.Error())
	})
}

func (r *DataConnectServiceReconciler) reconcileDatabaseClaim(ctx context.Context, cr *dchv1alpha1.DataConnectService) (string, error) {
	if cr.UID == "" {
		return "DatabaseClaimInvalid", fmt.Errorf("DataConnectService UID is required for an isolated database claim")
	}
	claim := databaseClaimFor(cr)
	derived := &corev1.Secret{}
	derivedKey := client.ObjectKey{Name: nameDatabaseConfig, Namespace: cr.Namespace}
	if err := r.Get(ctx, derivedKey, derived); err != nil && !apierrors.IsNotFound(err) {
		return reasonDatabaseClaimError, fmt.Errorf("reading DCH database Secret: %w", err)
	}
	if derived.ResourceVersion != "" && !metav1.IsControlledBy(derived, cr) {
		return "DatabaseSecretConflict", fmt.Errorf("secret %s/%s already exists and is not owned by this DataConnectService", cr.Namespace, nameDatabaseConfig)
	}

	service := &unstructured.Unstructured{}
	service.SetGroupVersionKind(databaseServiceGVK)
	if err := r.Get(ctx, client.ObjectKey{Name: "default-db-operator"}, service); err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return reasonDatabaseServiceUnavailable, fmt.Errorf("shared database service is not installed; disable createDatabaseClaim or enable DatabaseService")
		}
		return reasonDatabaseServiceUnavailable, fmt.Errorf("reading shared database service: %w", err)
	}
	if !unstructuredReady(service) {
		return reasonDatabaseServicePending, fmt.Errorf("waiting for shared database service to become Ready")
	}
	current, reason, err := r.ensureApplicationClaim(ctx, cr, claim)
	if err != nil {
		return reason, err
	}
	return r.syncDatabaseClaimSecret(ctx, cr, current, derived)
}

func (r *DataConnectServiceReconciler) ensureApplicationClaim(ctx context.Context, cr *dchv1alpha1.DataConnectService, claim *unstructured.Unstructured) (*unstructured.Unstructured, string, error) {
	current := claim.DeepCopy()
	if err := r.Get(ctx, client.ObjectKeyFromObject(claim), current); err != nil {
		if apierrors.IsNotFound(err) {
			if err := controllerutil.SetControllerReference(cr, claim, r.Scheme); err != nil {
				return nil, reasonDatabaseClaimError, fmt.Errorf("setting database claim ownership: %w", err)
			}
			if err := r.Create(ctx, claim); err != nil && !apierrors.IsAlreadyExists(err) {
				return nil, reasonDatabaseClaimError, fmt.Errorf("creating database claim: %w", err)
			}
			return nil, reasonDatabaseClaimPending, fmt.Errorf("waiting for DatabaseClaim %s to be provisioned", claim.GetName())
		}
		if meta.IsNoMatchError(err) {
			return nil, reasonDatabaseServiceUnavailable, fmt.Errorf("DatabaseClaim API is not installed yet")
		}
		return nil, reasonDatabaseClaimError, fmt.Errorf("reading database claim: %w", err)
	}
	if !metav1.IsControlledBy(current, cr) || !databaseClaimSpecMatches(current, claim) {
		return nil, "DatabaseClaimConflict", fmt.Errorf("DatabaseClaim %s/%s is not owned by this application or has unexpected configuration", cr.Namespace, claim.GetName())
	}
	if !claimProvisioned(current) {
		conditions, _, _ := unstructured.NestedSlice(current.Object, dbStatusField, "conditions")
		for _, item := range conditions {
			condition, ok := item.(map[string]any)
			if !ok || condition[dbConditionTypeField] != "Provisioned" || condition[dbStatusField] != "False" {
				continue
			}
			reason, _ := condition["reason"].(string)
			if reason != "ProviderBound" {
				return nil, "DatabaseClaimFailed", fmt.Errorf("DatabaseClaim %s is not provisioned (reason: %s)", claim.GetName(), reason)
			}
		}
		return nil, reasonDatabaseClaimPending, fmt.Errorf("waiting for DatabaseClaim %s to be provisioned", claim.GetName())
	}
	return current, "", nil
}

// The API server defaults an omitted provider reference to an empty object.
// Ignore only that equivalent representation; all other spec fields, including
// a nonempty provider selection, must still match the application-owned claim.
func databaseClaimSpecMatches(current, desired *unstructured.Unstructured) bool {
	currentSpec, found, err := unstructured.NestedMap(current.Object, "spec")
	if err != nil || !found {
		return false
	}
	if provider, present := currentSpec["provider"]; present {
		empty, ok := provider.(map[string]any)
		if !ok || len(empty) != 0 {
			return false
		}
		delete(currentSpec, "provider")
	}
	desiredSpec, found, err := unstructured.NestedMap(desired.Object, "spec")
	return err == nil && found && reflect.DeepEqual(currentSpec, desiredSpec)
}

func (r *DataConnectServiceReconciler) syncDatabaseClaimSecret(ctx context.Context, cr *dchv1alpha1.DataConnectService, claim *unstructured.Unstructured, derived *corev1.Secret) (string, error) {
	secretName, _, _ := unstructured.NestedString(claim.Object, dbStatusField, "connection", "secretRef", "name")
	if secretName != claim.GetName() {
		return reasonDatabaseClaimPending, fmt.Errorf("waiting for the expected database claim credentials Secret")
	}
	credentials := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: secretName, Namespace: cr.Namespace}, credentials); err != nil {
		if apierrors.IsNotFound(err) {
			return reasonDatabaseClaimPending, fmt.Errorf("waiting for database claim credentials Secret")
		}
		return reasonDatabaseClaimError, fmt.Errorf("reading database claim credentials: %w", err)
	}
	if !metav1.IsControlledBy(credentials, claim) {
		return "DatabaseClaimConflict", fmt.Errorf("database claim credentials Secret has an unexpected owner")
	}
	data, err := dchDatabaseSecretData(credentials.Data)
	if err != nil {
		return "DatabaseClaimInvalid", err
	}
	if derived.ResourceVersion == "" {
		derived = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: nameDatabaseConfig, Namespace: cr.Namespace}, Type: corev1.SecretTypeOpaque, Data: data}
		if err := controllerutil.SetControllerReference(cr, derived, r.Scheme); err != nil {
			return reasonDatabaseClaimError, fmt.Errorf("setting DCH database Secret ownership: %w", err)
		}
		if err := r.Create(ctx, derived); err != nil {
			return reasonDatabaseClaimError, fmt.Errorf("creating DCH database Secret: %w", err)
		}
	} else if !reflect.DeepEqual(derived.Data, data) {
		derived.Data = data
		if err := r.Update(ctx, derived); err != nil {
			return reasonDatabaseClaimError, fmt.Errorf("updating DCH database Secret: %w", err)
		}
	}
	return "", nil
}

func unstructuredReady(obj *unstructured.Unstructured) bool {
	conditions, _, _ := unstructured.NestedSlice(obj.Object, dbStatusField, "conditions")
	for _, item := range conditions {
		condition, ok := item.(map[string]any)
		if ok && condition[dbConditionTypeField] == conditionTypeReady {
			return condition[dbStatusField] == "True"
		}
	}
	return false
}

func dchDatabaseSecretData(credentials map[string][]byte) (map[string][]byte, error) {
	fields := make(map[string]string, 6)
	for _, key := range []string{dbFieldHost, dbFieldPort, dbFieldUser, dbFieldPassword, dbFieldName, dbFieldSSLMode} {
		value := strings.TrimSpace(string(credentials[key]))
		if value == "" {
			return nil, fmt.Errorf("database claim credentials missing required key %q", key)
		}
		fields[key] = value
	}
	if strings.ContainsAny(fields[dbFieldHost], "\r\n") || strings.ContainsAny(fields[dbFieldPort], "\r\n") {
		return nil, fmt.Errorf("invalid host or port in database claim credentials")
	}
	port, err := strconv.Atoi(fields[dbFieldPort])
	if err != nil || port <= 0 || port > 65535 {
		return nil, fmt.Errorf("invalid port in database claim credentials")
	}
	mode := fields[dbFieldSSLMode]
	switch mode {
	case "disable", "require", sslModeVerifyCA, sslModeVerifyFull:
	default:
		return nil, fmt.Errorf("unsupported sslmode in database claim credentials")
	}
	ca := bytes.TrimSpace(credentials["ca.crt"])
	if (mode == sslModeVerifyCA || mode == sslModeVerifyFull) && len(ca) == 0 {
		return nil, fmt.Errorf("database claim credentials require ca.crt for TLS verification")
	}
	dbURL := &url.URL{
		Scheme: "postgresql",
		User:   url.UserPassword(fields[dbFieldUser], fields[dbFieldPassword]),
		Host:   net.JoinHostPort(fields[dbFieldHost], fields[dbFieldPort]),
		Path:   "/" + fields[dbFieldName],
	}
	query := url.Values{dbFieldSSLMode: {mode}}
	data := map[string][]byte{}
	if len(ca) > 0 {
		data["postgresql-ca.crt"] = bytes.Clone(credentials["ca.crt"])
		if mode == sslModeVerifyCA || mode == sslModeVerifyFull {
			query.Set("sslrootcert", "/secrets/postgresql-ca.crt")
		}
	}
	dbURL.RawQuery = query.Encode()
	encoded, err := toml.Marshal(map[string]any{"database": map[string]string{"url": dbURL.String()}})
	if err != nil {
		return nil, fmt.Errorf("encoding DCH database configuration: %w", err)
	}
	data[nameSecretConfigTOML] = encoded
	return data, nil
}
