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
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	dchv1alpha1 "github.com/opendatahub-io/data-connect-hub/dc-controller/api/dataconnecthub/v1alpha1"
)

const (
	traceLogLevel = "trace"
	debugLogLevel = "debug"

	// testCRName is the CR name shared by the helm values and rendering
	// tests; testFlightServiceName is the expected flight resource name for
	// a CR with this name (see flightServiceResourceName).
	testCRName            = "default-dcs"
	testFlightServiceName = "default-dcs-flight"
)

func envNames(env []any) []string {
	names := make([]string, 0, len(env))
	for _, e := range env {
		entry, _ := e.(map[string]any)
		names = append(names, entry["name"].(string))
	}
	return names
}

func countRustLog(env []any) int {
	count := 0
	for _, n := range envNames(env) {
		if n == rustLogEnvName {
			count++
		}
	}
	return count
}

func TestBuildHelmValuesHTTPRouteName(t *testing.T) {
	cr := &dchv1alpha1.DataConnectService{
		ObjectMeta: metav1.ObjectMeta{Name: testCRName},
	}
	r := &DataConnectServiceReconciler{}
	values, err := r.buildHelmValues(cr, &platformConfig{}, RenderOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if values["httpRouteName"] != "dch-default-dcs-route" {
		t.Fatalf("expected httpRouteName derived from CR name, got %v", values["httpRouteName"])
	}
}

func TestBuildAuditValues(t *testing.T) {
	tests := []struct {
		name           string
		audit          *dchv1alpha1.Audit
		wantEnabled    bool
		wantLogQueries bool
	}{
		{name: "nil audit enables logging by default", audit: nil, wantEnabled: true, wantLogQueries: false},
		{name: "unset enabled enables logging by default", audit: &dchv1alpha1.Audit{}, wantEnabled: true, wantLogQueries: false},
		{name: "explicit false disables logging", audit: &dchv1alpha1.Audit{Enabled: ptr.To(false)}, wantEnabled: false, wantLogQueries: false},
		{name: "enabled turns on logging", audit: &dchv1alpha1.Audit{Enabled: ptr.To(true)}, wantEnabled: true, wantLogQueries: false},
		{name: "logQueries unset omits query logging", audit: &dchv1alpha1.Audit{Enabled: ptr.To(true), LogQueries: ptr.To(false)}, wantEnabled: true, wantLogQueries: false},
		{name: "logQueries enabled turns on query logging", audit: &dchv1alpha1.Audit{Enabled: ptr.To(true), LogQueries: ptr.To(true)}, wantEnabled: true, wantLogQueries: true},
		{name: "logQueries without enabled defaults audit on", audit: &dchv1alpha1.Audit{LogQueries: ptr.To(true)}, wantEnabled: true, wantLogQueries: true},
		{name: "logQueries cannot be enabled while audit is disabled", audit: &dchv1alpha1.Audit{Enabled: ptr.To(false), LogQueries: ptr.To(true)}, wantEnabled: false, wantLogQueries: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := buildAuditValues(tt.audit)
			if got[keyEnabled] != tt.wantEnabled {
				t.Fatalf("buildAuditValues(%v) = %v, want enabled=%v", tt.audit, got, tt.wantEnabled)
			}
			if got[keyLogQueries] != tt.wantLogQueries {
				t.Fatalf("buildAuditValues(%v) = %v, want logQueries=%v", tt.audit, got, tt.wantLogQueries)
			}
		})
	}
}

func TestWithDefaultEnv(t *testing.T) {
	existing := []any{
		map[string]any{keyName: rustLogEnvName, keyValue: debugLogLevel},
		map[string]any{keyName: "OTHER", keyValue: "x"},
	}
	got := withDefaultRustLogEnv(existing)
	if countRustLog(got) != 1 {
		t.Fatalf("expected no duplicate RUST_LOG, got %v", envNames(got))
	}
	if got[0].(map[string]any)["value"] != debugLogLevel {
		t.Fatalf("expected existing entry to be preserved, got %v", got[0])
	}

	got = withDefaultRustLogEnv(nil)
	if countRustLog(got) != 1 {
		t.Fatalf("expected default RUST_LOG to be added, got %v", envNames(got))
	}
	if got[0].(map[string]any)["value"] != defaultRustLogLevel {
		t.Fatalf("expected default value info, got %v", got[0])
	}
}

func TestBuildRestServiceValuesEnvDefault(t *testing.T) {
	cr := &dchv1alpha1.DataConnectService{}
	rest, err := buildRestServiceValues(cr, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if countRustLog(rest["env"].([]any)) != 1 {
		t.Fatalf("expected exactly one default RUST_LOG, got %v", envNames(rest["env"].([]any)))
	}

	cr = &dchv1alpha1.DataConnectService{
		Spec: dchv1alpha1.DataConnectServiceSpec{
			RestService: &dchv1alpha1.ServiceOverrides{
				Env: []corev1.EnvVar{{Name: rustLogEnvName, Value: debugLogLevel}},
			},
		},
	}
	rest, err = buildRestServiceValues(cr, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	env := rest["env"].([]any)
	if countRustLog(env) != 1 {
		t.Fatalf("expected exactly one RUST_LOG, got %v", envNames(env))
	}
	if env[0].(map[string]any)["value"] != debugLogLevel {
		t.Fatalf("expected CR-provided value to win, got %v", env[0])
	}
}

func TestBuildFlightServiceValuesEnvDefault(t *testing.T) {
	cr := &dchv1alpha1.DataConnectService{
		ObjectMeta: metav1.ObjectMeta{Name: testCRName},
		Spec: dchv1alpha1.DataConnectServiceSpec{
			FlightService: &dchv1alpha1.FlightServiceConfig{},
		},
	}
	f, err := buildFlightServiceValues(cr, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if f == nil {
		t.Fatal("expected flight values, got nil")
	}
	if f[keyName] != testFlightServiceName {
		t.Fatalf("expected flight name derived from CR name, got %v", f[keyName])
	}
	if countRustLog(f["env"].([]any)) != 1 {
		t.Fatalf("expected exactly one default RUST_LOG, got %v", envNames(f["env"].([]any)))
	}

	cr.Spec.FlightService.Env = []corev1.EnvVar{{Name: rustLogEnvName, Value: traceLogLevel}}
	f, err = buildFlightServiceValues(cr, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	env := f["env"].([]any)
	if countRustLog(env) != 1 {
		t.Fatalf("expected exactly one RUST_LOG, got %v", envNames(env))
	}
	if env[0].(map[string]any)[keyValue] != traceLogLevel {
		t.Fatalf("expected CR-provided value to win, got %v", env[0])
	}

	// Omitting flightService in the spec still renders default flight
	// values, so Flight is always deployed.
	cr.Spec.FlightService = nil
	f, err = buildFlightServiceValues(cr, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if f == nil {
		t.Fatal("expected default flight values, got nil")
	}
	if f[keyName] != testFlightServiceName {
		t.Fatalf("expected flight name derived from CR name, got %v", f[keyName])
	}
	if countRustLog(f["env"].([]any)) != 1 {
		t.Fatalf("expected exactly one default RUST_LOG, got %v", envNames(f["env"].([]any)))
	}
}

func TestBuildRestServiceValuesImagePullPolicy(t *testing.T) {
	policy := corev1.PullIfNotPresent
	cr := &dchv1alpha1.DataConnectService{
		Spec: dchv1alpha1.DataConnectServiceSpec{
			RestService: &dchv1alpha1.ServiceOverrides{ImagePullPolicy: &policy},
		},
	}
	rest, err := buildRestServiceValues(cr, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if rest[keyImagePullPolicy] != string(corev1.PullIfNotPresent) {
		t.Fatalf("expected rest imagePullPolicy %q, got %v", corev1.PullIfNotPresent, rest[keyImagePullPolicy])
	}
}

func TestBuildFlightServiceValuesImagePullPolicy(t *testing.T) {
	policy := corev1.PullAlways
	cr := &dchv1alpha1.DataConnectService{
		ObjectMeta: metav1.ObjectMeta{Name: testCRName},
		Spec: dchv1alpha1.DataConnectServiceSpec{
			FlightService: &dchv1alpha1.FlightServiceConfig{
				ServiceOverrides: dchv1alpha1.ServiceOverrides{ImagePullPolicy: &policy},
			},
		},
	}
	f, err := buildFlightServiceValues(cr, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if f[keyImagePullPolicy] != string(corev1.PullAlways) {
		t.Fatalf("expected flight imagePullPolicy %q, got %v", corev1.PullAlways, f[keyImagePullPolicy])
	}
}

func TestValidateVolumesRejectsUnsafeSources(t *testing.T) {
	vols := []corev1.Volume{
		{Name: "data", VolumeSource: corev1.VolumeSource{
			HostPath: &corev1.HostPathVolumeSource{Path: "/host"},
		}},
		{Name: "nfs", VolumeSource: corev1.VolumeSource{
			NFS: &corev1.NFSVolumeSource{Server: "nfs.example.com", Path: "/export"},
		}},
		{Name: "flex", VolumeSource: corev1.VolumeSource{
			FlexVolume: &corev1.FlexVolumeSource{Driver: "example.com/driver"},
		}},
	}
	for _, v := range vols {
		if err := validateVolumes([]corev1.Volume{v}); err == nil {
			t.Fatalf("expected error for %q volume", v.Name)
		}
	}
}

func TestValidateVolumesAllowsSafeTypes(t *testing.T) {
	vols := []corev1.Volume{
		{Name: "cfg", VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "my-cm"},
			},
		}},
		{Name: "sec", VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: "my-secret"},
		}},
		{Name: "scratch", VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{},
		}},
		{Name: "pvc", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "my-pvc"},
		}},
		{Name: "proj", VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{},
		}},
		{Name: "downward", VolumeSource: corev1.VolumeSource{
			DownwardAPI: &corev1.DownwardAPIVolumeSource{},
		}},
		{Name: "csi", VolumeSource: corev1.VolumeSource{
			CSI: &corev1.CSIVolumeSource{Driver: "csi.example.com"},
		}},
		{Name: "ephemeral", VolumeSource: corev1.VolumeSource{
			Ephemeral: &corev1.EphemeralVolumeSource{},
		}},
	}
	if err := validateVolumes(vols); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestToUnstructuredSlicePreservesAllFields(t *testing.T) {
	optional := true
	envs := []corev1.EnvVar{
		{Name: "FROM_SECRET", ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "s"},
				Key:                  "k",
				Optional:             &optional,
			},
		}},
		{Name: "FROM_FIELD", ValueFrom: &corev1.EnvVarSource{
			ResourceFieldRef: &corev1.ResourceFieldSelector{
				Resource: "limits.cpu",
			},
		}},
	}

	result, err := toUnstructuredSlice(envs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 2 {
		t.Fatalf("expected 2 items, got %d", len(result))
	}

	// Verify optional field is preserved
	entry0 := result[0].(map[string]any)
	vf := entry0["valueFrom"].(map[string]any)
	skr := vf["secretKeyRef"].(map[string]any)
	if skr["optional"] != true {
		t.Fatalf("expected optional=true to be preserved, got %v", skr["optional"])
	}

	// Verify resourceFieldRef is preserved
	entry1 := result[1].(map[string]any)
	vf1 := entry1["valueFrom"].(map[string]any)
	if _, ok := vf1["resourceFieldRef"]; !ok {
		t.Fatal("expected resourceFieldRef to be preserved")
	}
}

func TestResourcesPreservesEphemeralStorage(t *testing.T) {
	cr := &dchv1alpha1.DataConnectService{
		Spec: dchv1alpha1.DataConnectServiceSpec{
			RestService: &dchv1alpha1.ServiceOverrides{
				Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:              resource.MustParse("100m"),
						corev1.ResourceEphemeralStorage: resource.MustParse("1Gi"),
					},
				},
			},
		},
	}
	rest, err := buildRestServiceValues(cr, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	res := rest[keyResources].(map[string]any)
	requests := res["requests"].(map[string]any)
	if _, ok := requests["ephemeral-storage"]; !ok {
		t.Fatal("expected ephemeral-storage to be preserved in resources")
	}
}

func TestHostPathVolumeRejectedInRestService(t *testing.T) {
	cr := &dchv1alpha1.DataConnectService{
		Spec: dchv1alpha1.DataConnectServiceSpec{
			RestService: &dchv1alpha1.ServiceOverrides{
				Volumes: []corev1.Volume{
					{Name: "bad", VolumeSource: corev1.VolumeSource{
						HostPath: &corev1.HostPathVolumeSource{Path: "/host"},
					}},
				},
			},
		},
	}
	_, err := buildRestServiceValues(cr, nil)
	if err == nil {
		t.Fatal("expected error for hostPath volume in rest service")
	}
}

func TestBuildConnectorsMapRendersSettings(t *testing.T) {
	enabled := true
	connectors, err := buildConnectorsMap([]dchv1alpha1.ConnectorConfig{{
		Name:                   testSQLiteConnector,
		Enabled:                &enabled,
		ConnectionTimeout:      &metav1.Duration{Duration: 30 * time.Second},
		RequestTimeout:         &metav1.Duration{Duration: 45 * time.Second},
		ReadTimeout:            &metav1.Duration{Duration: 15 * time.Second},
		MaxBinaryResponseBytes: ptr.To(int64(1024)),
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"enabled":                   true,
		"connection_timeout_secs":   int64(30),
		"request_timeout_secs":      int64(45),
		"read_timeout_secs":         int64(15),
		"max_binary_response_bytes": int64(1024),
	}
	if !reflect.DeepEqual(connectors[testSQLiteConnector], want) {
		t.Fatalf("sqlite section = %#v, want %#v", connectors[testSQLiteConnector], want)
	}
}

func TestBuildConnectorsMapZeroRequestTimeout(t *testing.T) {
	// 0s disables the statement cap, but only for the postgres and sqlite connectors.
	enabled := true
	zero := &metav1.Duration{Duration: 0}
	for _, connectorName := range []string{testPostgresConnector, testSQLiteConnector} {
		connectors, err := buildConnectorsMap([]dchv1alpha1.ConnectorConfig{{
			Name:           connectorName,
			Enabled:        &enabled,
			RequestTimeout: zero,
		}})
		if err != nil {
			t.Fatal(err)
		}
		section := connectors[connectorName].(map[string]any)
		if section["request_timeout_secs"] != int64(0) {
			t.Errorf("expected connectors.%s.request_timeout_secs=0, got %v", connectorName, section["request_timeout_secs"])
		}
	}
}

func TestBuildConnectorsMapRejectsInvalidTimeouts(t *testing.T) {
	enabled := true
	zero := &metav1.Duration{Duration: 0}
	tests := []struct {
		name        string
		connector   dchv1alpha1.ConnectorConfig
		expectedErr string
	}{
		{
			name:        "zero requestTimeout for an HTTP connector",
			connector:   dchv1alpha1.ConnectorConfig{Name: "elasticsearch", Enabled: &enabled, RequestTimeout: zero},
			expectedErr: testZeroRequestTimeoutHint,
		},
		{
			name:        "zero connectionTimeout for postgres",
			connector:   dchv1alpha1.ConnectorConfig{Name: testPostgresConnector, Enabled: &enabled, ConnectionTimeout: zero},
			expectedErr: testZeroRequestTimeoutHint,
		},
		{
			name:        "zero readTimeout for sqlite",
			connector:   dchv1alpha1.ConnectorConfig{Name: testSQLiteConnector, Enabled: &enabled, ReadTimeout: zero},
			expectedErr: testZeroRequestTimeoutHint,
		},
		{
			name:        "sub-second requestTimeout for postgres",
			connector:   dchv1alpha1.ConnectorConfig{Name: testPostgresConnector, Enabled: &enabled, RequestTimeout: &metav1.Duration{Duration: 500 * time.Millisecond}},
			expectedErr: "must be a positive whole number of seconds",
		},
		{
			name:        "negative requestTimeout for postgres",
			connector:   dchv1alpha1.ConnectorConfig{Name: testPostgresConnector, Enabled: &enabled, RequestTimeout: &metav1.Duration{Duration: -5 * time.Second}},
			expectedErr: "must be a positive whole number of seconds",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := buildConnectorsMap([]dchv1alpha1.ConnectorConfig{tt.connector})
			if err == nil || !strings.Contains(err.Error(), tt.expectedErr) {
				t.Fatalf("expected error containing %q, got: %v", tt.expectedErr, err)
			}
		})
	}
}

func TestBuildConnectorsMapRejectsNegativeBinaryLimit(t *testing.T) {
	enabled := true
	_, err := buildConnectorsMap([]dchv1alpha1.ConnectorConfig{
		{Name: "s3", Enabled: &enabled, MaxBinaryResponseBytes: ptr.To(int64(-1))},
	})
	if err == nil || !strings.Contains(err.Error(), "must not be negative") {
		t.Fatalf("expected negative limit error, got: %v", err)
	}
}

func TestBuildConnectorsMapBinaryLimit(t *testing.T) {
	enabled := true
	connectors, err := buildConnectorsMap([]dchv1alpha1.ConnectorConfig{
		{Name: "s3", Enabled: &enabled, MaxBinaryResponseBytes: ptr.To(int64(1024))},
		{Name: testURIConnector, Enabled: &enabled, MaxBinaryResponseBytes: ptr.To(int64(0))},
	})
	if err != nil {
		t.Fatal(err)
	}
	s3 := connectors["s3"].(map[string]any)
	if s3["max_binary_response_bytes"] != int64(1024) {
		t.Errorf("expected connectors.s3.max_binary_response_bytes=1024, got %v", s3["max_binary_response_bytes"])
	}
	uri := connectors[testURIConnector].(map[string]any)
	if uri["max_binary_response_bytes"] != int64(0) {
		t.Errorf("expected connectors.uri.max_binary_response_bytes=0, got %v", uri["max_binary_response_bytes"])
	}
	if _, exists := uri["connection_timeout_secs"]; exists {
		t.Error("expected no connection_timeout_secs for uri when not set in the CR")
	}
}

func TestBuildConnectorsMapURIOriginPolicy(t *testing.T) {
	allowAll := false
	connectors, err := buildConnectorsMap([]dchv1alpha1.ConnectorConfig{{
		Name:            testURIConnector,
		AllowedOrigins:  []string{testURIAllowedOrigin, testURIAllowedPrivateOrigin},
		AllowAllOrigins: &allowAll,
	}})
	if err != nil {
		t.Fatal(err)
	}
	uri := connectors[testURIConnector].(map[string]any)
	if got, want := uri["allowed_origins"], []any{testURIAllowedOrigin, testURIAllowedPrivateOrigin}; !reflect.DeepEqual(got, want) {
		t.Errorf("allowed_origins = %#v, want %#v", got, want)
	}
	if got := uri["allow_all_origins"]; got != false {
		t.Errorf("allow_all_origins = %#v, want false", got)
	}
}

func TestBuildConnectorsMapURIOriginPolicyRejectsConflictingSettings(t *testing.T) {
	allowAll := true
	_, err := buildConnectorsMap([]dchv1alpha1.ConnectorConfig{{
		Name:            testURIConnector,
		AllowedOrigins:  []string{testURIAllowedOrigin},
		AllowAllOrigins: &allowAll,
	}})
	if err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Fatalf("expected mutually exclusive URI policy error, got: %v", err)
	}
}

func TestBuildConnectorsMapURIOriginPolicyRejectsInvalidOrigin(t *testing.T) {
	_, err := buildConnectorsMap([]dchv1alpha1.ConnectorConfig{
		{Name: testURIConnector, AllowedOrigins: []string{"not-an-origin"}},
	})
	if err == nil || !strings.Contains(err.Error(), `allowedOrigins entry "not-an-origin"`) {
		t.Fatalf("expected invalid URI origin error, got: %v", err)
	}
}
