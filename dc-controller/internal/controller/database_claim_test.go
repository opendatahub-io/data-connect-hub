package controller

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

func TestDatabaseClaimCredentialsForDCH(t *testing.T) {
	data, err := dchDatabaseSecretData(map[string][]byte{
		dbFieldHost: []byte("2001:db8::1"), dbFieldPort: []byte("5432"), dbFieldUser: []byte("dch"),
		dbFieldPassword: []byte("a@:/?#%b"), dbFieldName: []byte("dch"),
		dbFieldSSLMode: []byte(sslModeVerifyFull), "ca.crt": []byte("test-ca"),
	})
	require.NoError(t, err)
	var config struct {
		Database struct {
			URL string `toml:"url"`
		} `toml:"database"`
	}
	require.NoError(t, toml.Unmarshal(data[nameSecretConfigTOML], &config))
	parsed, err := url.Parse(config.Database.URL)
	require.NoError(t, err)
	password, ok := parsed.User.Password()
	require.True(t, ok)
	require.Equal(t, "a@:/?#%b", password)
	require.Equal(t, "[2001:db8::1]:5432", parsed.Host)
	require.Equal(t, sslModeVerifyFull, parsed.Query().Get(dbFieldSSLMode))
	require.Equal(t, "/secrets/postgresql-ca.crt", parsed.Query().Get("sslrootcert"))
	require.Equal(t, "test-ca", string(data["postgresql-ca.crt"]))
	require.NotContains(t, string(data[nameSecretConfigTOML]), "a@:/?#%b", "password must be URL-encoded")
	for _, tc := range []struct{ name, key, value string }{
		{"missing password", dbFieldPassword, ""},
		{"invalid sslmode", dbFieldSSLMode, "prefer"},
		{"bad port", dbFieldPort, "bogus"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := map[string][]byte{dbFieldHost: []byte("db"), dbFieldPort: []byte("5432"), dbFieldUser: []byte("dch"), dbFieldPassword: []byte("password"), dbFieldName: []byte("dch"), dbFieldSSLMode: []byte("require")}
			input[tc.key] = []byte(tc.value)
			_, err := dchDatabaseSecretData(input)
			require.Error(t, err)
			require.NotContains(t, err.Error(), "original", "never include a credential value in status errors")
		})
	}
}

func TestDatabaseClaimSpecMatchesAPIDefaultsButRejectsOtherChanges(t *testing.T) {
	app := &dchv1alpha1.DataConnectService{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", UID: types.UID("01234567-89ab-cdef-0123-456789abcdef")},
	}
	desired := databaseClaimFor(app)
	for _, tc := range []struct {
		name   string
		alter  func(map[string]any)
		accept bool
	}{
		{"unchanged", func(map[string]any) {}, true},
		{"api-defaulted empty provider", func(spec map[string]any) { spec["provider"] = map[string]any{} }, true},
		{"different provider", func(spec map[string]any) { spec["provider"] = map[string]any{resourceNameField: "unrelated-provider"} }, false},
		{"different database", func(spec map[string]any) { spec["database"] = "unrelated-database" }, false},
		{"different access", func(spec map[string]any) { spec["access"] = "ReadOnly" }, false},
		{"different deletion policy", func(spec map[string]any) { spec["deletionPolicy"] = "Delete" }, false},
		{"foreign secret name", func(spec map[string]any) { spec["secretName"] = "unrelated-secret" }, false},
		{"foreign extensions", func(spec map[string]any) { spec["extensions"] = []any{"vector"} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := desired.DeepCopy()
			tc.alter(current.Object["spec"].(map[string]any))
			require.Equal(t, tc.accept, databaseClaimSpecMatches(current, desired))
		})
	}
}

func TestDatabaseClaimOptInAndCredentialRefresh(t *testing.T) {
	const testNamespace = "app"
	const apiVersionField = "apiVersion"
	ctx := context.Background()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, dchv1alpha1.AddToScheme(scheme))
	app := &dchv1alpha1.DataConnectService{
		ObjectMeta: metav1.ObjectMeta{Name: "example", Namespace: testNamespace, UID: types.UID("01234567-89ab-cdef-0123-456789abcdef")},
		Spec:       dchv1alpha1.DataConnectServiceSpec{CreateDatabaseClaim: true},
	}
	service := &unstructured.Unstructured{Object: map[string]any{
		apiVersionField: databaseServiceGVK.GroupVersion().String(), gatewayKindField: databaseServiceGVK.Kind,
		testMetadataKey: map[string]any{"name": "default-db-operator"},
		dbStatusField:   map[string]any{"conditions": []any{map[string]any{dbConditionTypeField: conditionTypeReady, dbStatusField: "True"}}},
	}}
	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(app, service).Build()
	r := &DataConnectServiceReconciler{Client: cli, Scheme: scheme}
	reason, err := r.reconcileDatabaseClaim(ctx, app)
	require.Error(t, err)
	require.Equal(t, "DatabaseClaimPending", reason)
	claim := databaseClaimFor(app)
	require.NoError(t, cli.Get(ctx, client.ObjectKeyFromObject(claim), claim))
	require.True(t, metav1.IsControlledBy(claim, app))
	require.Equal(t, "Retain", claim.Object["spec"].(map[string]any)["deletionPolicy"])
	claim.SetUID("database-claim-uid")
	claim.Object["spec"].(map[string]any)["provider"] = map[string]any{}
	claim.Object[dbStatusField] = map[string]any{
		"conditions": []any{map[string]any{dbConditionTypeField: "Provisioned", dbStatusField: "True"}},
		"connection": map[string]any{"secretRef": map[string]any{"name": claim.GetName()}},
	}
	require.NoError(t, cli.Update(ctx, claim))
	source := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: claim.GetName(), Namespace: app.Namespace}, Data: map[string][]byte{
		dbFieldHost: []byte("db.example"), dbFieldPort: []byte("5432"), dbFieldUser: []byte("dch"),
		dbFieldPassword: []byte("original"), dbFieldName: []byte("dch"), dbFieldSSLMode: []byte("require"),
	}}
	require.NoError(t, controllerutil.SetControllerReference(claim, source, scheme))
	require.NoError(t, cli.Create(ctx, source))
	reason, err = r.reconcileDatabaseClaim(ctx, app)
	require.NoError(t, err)
	require.Empty(t, reason)
	derived := &corev1.Secret{}
	derivedKey := client.ObjectKey{Namespace: app.Namespace, Name: nameDatabaseConfig}
	require.NoError(t, cli.Get(ctx, derivedKey, derived))
	require.True(t, metav1.IsControlledBy(derived, app))
	require.Contains(t, string(derived.Data[nameSecretConfigTOML]), "original")

	source.Data[dbFieldPassword] = []byte("changed")
	require.NoError(t, cli.Update(ctx, source))
	reason, err = r.reconcileDatabaseClaim(ctx, app)
	require.NoError(t, err)
	require.Empty(t, reason)
	require.NoError(t, cli.Get(ctx, derivedKey, derived))
	require.Contains(t, string(derived.Data[nameSecretConfigTOML]), "changed")
	require.NotContains(t, string(derived.Data[nameSecretConfigTOML]), "original")

	derived.OwnerReferences = nil
	require.NoError(t, cli.Update(ctx, derived))
	reason, err = r.reconcileDatabaseClaim(ctx, app)
	require.Error(t, err)
	require.Equal(t, "DatabaseSecretConflict", reason)
	require.True(t, strings.Contains(err.Error(), "not owned"))
}

func TestDatabaseClaimRequiresServiceBeforeCreatingAnything(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, dchv1alpha1.AddToScheme(scheme))
	app := &dchv1alpha1.DataConnectService{ObjectMeta: metav1.ObjectMeta{Name: "example", Namespace: "app", UID: types.UID("01234567-89ab-cdef-0123-456789abcdef")}}
	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(app).Build()
	r := &DataConnectServiceReconciler{Client: cli, Scheme: scheme}
	reason, err := r.reconcileDatabaseClaim(t.Context(), app)
	require.Error(t, err)
	require.Equal(t, reasonDatabaseServiceUnavailable, reason)
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: nameDatabaseConfig, Namespace: app.Namespace}}
	require.NoError(t, cli.Create(t.Context(), secret))
	reason, err = r.reconcileDatabaseClaim(t.Context(), app)
	require.Error(t, err)
	require.Equal(t, "DatabaseSecretConflict", reason)
}
