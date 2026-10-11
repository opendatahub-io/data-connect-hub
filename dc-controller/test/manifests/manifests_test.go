package manifests_test

import (
	"bytes"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/kustomize/api/krusty"
	"sigs.k8s.io/kustomize/kyaml/filesys"
	"sigs.k8s.io/kustomize/kyaml/kio"
	"sigs.k8s.io/yaml"
)

const (
	nameKey           = "name"
	cpuKey            = "cpu"
	memoryKey         = "memory"
	requestsKey       = "requests"
	resourcesKey      = "resources"
	limitsKey         = "limits"
	audiencesKey      = "tokenReviewAudiences"
	enabledKey        = "enabled"
	logQueriesKey     = "logQueries"
	defaultTenant     = "opendatahub"
	defaultListenAddr = "0.0.0.0"
	memory256Mi       = "256Mi"
	testNamespace     = "test-ns"
)

const (
	envValueTrue  = "true"
	envValueFalse = "false"

	controllerNamespace = "dc-controller-system"
	defaultOverlay      = "default"
	openshiftOverlay    = "overlays/openshift"
	kindDeployment      = "Deployment"
)

func TestControllerManifestNamespaces(t *testing.T) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate manifest test")
	}
	controllerRoot := filepath.Clean(filepath.Join(filepath.Dir(filename), "..", ".."))
	clusterScopedKinds := map[string]bool{
		"ClusterRole":              true,
		"ClusterRoleBinding":       true,
		"CustomResourceDefinition": true,
		"Namespace":                true,
	}

	for _, overlay := range []string{defaultOverlay, openshiftOverlay} {
		t.Run(overlay, func(t *testing.T) {
			kustomizer := krusty.MakeKustomizer(krusty.MakeDefaultOptions())
			resMap, err := kustomizer.Run(filesys.MakeFsOnDisk(), filepath.Join(controllerRoot, "config", overlay))
			if err != nil {
				t.Fatalf("rendering controller manifests: %v", err)
			}

			found := map[string]bool{}
			for _, res := range resMap.Resources() {
				kind, name, namespace := res.GetKind(), res.GetName(), res.GetNamespace()
				key := kind + "/" + name
				found[key] = true
				if clusterScopedKinds[kind] {
					if namespace != "" {
						t.Errorf("cluster-scoped %s has namespace %q", key, namespace)
					}
				} else if namespace != controllerNamespace {
					t.Errorf("namespaced %s has namespace %q, want %q", key, namespace, controllerNamespace)
				}

				if kind != "RoleBinding" && kind != "ClusterRoleBinding" {
					continue
				}
				rendered, err := res.AsYAML()
				if err != nil {
					t.Fatalf("serializing %s: %v", key, err)
				}
				var binding struct {
					Subjects []struct {
						Kind      string `yaml:"kind"`
						Name      string `yaml:"name"`
						Namespace string `yaml:"namespace"`
					} `yaml:"subjects"`
				}
				if err := yaml.Unmarshal(rendered, &binding); err != nil {
					t.Fatalf("parsing %s: %v", key, err)
				}
				for _, subject := range binding.Subjects {
					if subject.Kind != "ServiceAccount" {
						continue
					}
					if subject.Name != "dc-controller-manager" || subject.Namespace != controllerNamespace {
						t.Errorf(
							"%s ServiceAccount subject = %s/%s, want %s/dc-controller-manager",
							key, subject.Namespace, subject.Name, controllerNamespace,
						)
					}
				}
			}

			for _, key := range []string{
				"Namespace/dc-controller-system",
				"Deployment/dc-controller-manager",
				"Service/dc-controller-metrics-service",
				"RoleBinding/dc-controller-leader-election-rolebinding",
				"ClusterRoleBinding/dc-controller-manager-rolebinding",
				"ClusterRoleBinding/dc-controller-metrics-auth-rolebinding",
			} {
				if !found[key] {
					t.Errorf("rendered manifests do not contain %s", key)
				}
			}
			if overlay == openshiftOverlay {
				for _, key := range []string{
					"ConfigMap/dc-controller-service-ca",
					"ServiceMonitor/metrics-monitor",
					"ClusterRole/tls-profile-reader",
					"ClusterRoleBinding/tls-profile-reader",
				} {
					if !found[key] {
						t.Errorf("OpenShift overlay does not contain %s", key)
					}
				}
			}
		})
	}
}

func TestControllerRunsAsNonRoot(t *testing.T) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate manifest test")
	}
	controllerRoot := filepath.Clean(filepath.Join(filepath.Dir(filename), "..", ".."))
	for _, overlay := range []string{defaultOverlay, openshiftOverlay, "overlays/xks"} {
		t.Run(overlay, func(t *testing.T) {
			kustomizer := krusty.MakeKustomizer(krusty.MakeDefaultOptions())
			resMap, err := kustomizer.Run(filesys.MakeFsOnDisk(), filepath.Join(controllerRoot, "config", overlay))
			if err != nil {
				t.Fatalf("rendering controller manifests: %v", err)
			}
			found := false
			for _, res := range resMap.Resources() {
				if res.GetKind() != kindDeployment {
					continue
				}
				found = true
				rendered, err := res.AsYAML()
				if err != nil {
					t.Fatalf("serializing controller Deployment: %v", err)
				}
				var deployment appsv1.Deployment
				if err := yaml.Unmarshal(rendered, &deployment); err != nil {
					t.Fatalf("parsing controller Deployment: %v", err)
				}
				pod := deployment.Spec.Template.Spec
				if pod.SecurityContext == nil || pod.SecurityContext.RunAsNonRoot == nil || !*pod.SecurityContext.RunAsNonRoot {
					t.Fatalf("controller Deployment %s must set pod runAsNonRoot=true", deployment.Name)
				}
				for _, container := range append(pod.Containers, pod.InitContainers...) {
					security := container.SecurityContext
					if security != nil && security.RunAsNonRoot != nil && !*security.RunAsNonRoot {
						t.Errorf("container %s must not override pod runAsNonRoot=true", container.Name)
					}
				}
			}
			if !found {
				t.Fatal("controller Deployment not found")
			}
		})
	}
}

func TestControllerMemoryLimit(t *testing.T) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate manifest test")
	}
	controllerRoot := filepath.Clean(filepath.Join(filepath.Dir(filename), "..", ".."))
	for _, overlay := range []string{defaultOverlay, openshiftOverlay, "overlays/xks"} {
		t.Run(overlay, func(t *testing.T) {
			kustomizer := krusty.MakeKustomizer(krusty.MakeDefaultOptions())
			resMap, err := kustomizer.Run(filesys.MakeFsOnDisk(), filepath.Join(controllerRoot, "config", overlay))
			if err != nil {
				t.Fatalf("rendering controller manifests: %v", err)
			}
			for _, res := range resMap.Resources() {
				if res.GetKind() != kindDeployment {
					continue
				}
				rendered, err := res.AsYAML()
				if err != nil {
					t.Fatalf("serializing controller Deployment: %v", err)
				}
				var deployment appsv1.Deployment
				if err := yaml.Unmarshal(rendered, &deployment); err != nil {
					t.Fatalf("parsing controller Deployment: %v", err)
				}
				for _, container := range deployment.Spec.Template.Spec.Containers {
					if container.Name != "manager" {
						continue
					}
					for _, env := range container.Env {
						if env.Name != "GOMEMLIMIT" {
							continue
						}
						if env.Value != "768MiB" || env.ValueFrom != nil {
							t.Fatalf("controller GOMEMLIMIT = %+v, want literal 768MiB", env)
						}
						if container.Resources.Limits.Memory().Cmp(resource.MustParse("1Gi")) != 0 {
							t.Fatalf("controller memory limit = %s, want 1Gi", container.Resources.Limits.Memory())
						}
						if container.Resources.Requests.Memory().Cmp(resource.MustParse("256Mi")) != 0 {
							t.Fatal("controller memory request must be 256Mi")
						}
						return
					}
					t.Fatal("controller must explicitly set GOMEMLIMIT")
				}
			}
			t.Fatal("controller Deployment not found")
		})
	}
	containerfile, err := os.ReadFile(filepath.Join(controllerRoot, "Containerfile.konflux"))
	if err != nil {
		t.Fatalf("reading controller Containerfile: %v", err)
	}
	_, runtimeStage, ok := strings.Cut(string(containerfile), "FROM ${RUNTIME_BASE_IMAGE}\n")
	if !ok || !strings.Contains(runtimeStage, "\nENV GOMEMLIMIT=768MiB\n") {
		t.Fatal("controller runtime image must set GOMEMLIMIT to 768MiB")
	}
}

func TestXKSMetricsNetworkPolicyUsesHTTPPort(t *testing.T) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate manifest test")
	}

	controllerRoot := filepath.Clean(filepath.Join(filepath.Dir(filename), "..", ".."))
	kustomizer := krusty.MakeKustomizer(krusty.MakeDefaultOptions())
	resMap, err := kustomizer.Run(filesys.MakeFsOnDisk(), filepath.Join(controllerRoot, "config", "overlays", "xks"))
	if err != nil {
		t.Fatalf("rendering XKS overlay: %v", err)
	}

	rendered, err := resMap.AsYaml()
	if err != nil {
		t.Fatalf("serializing XKS overlay: %v", err)
	}
	nodes, err := (&kio.ByteReader{Reader: strings.NewReader(string(rendered))}).Read()
	if err != nil {
		t.Fatalf("parsing XKS overlay: %v", err)
	}

	for _, node := range nodes {
		var object struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Spec struct {
				Ingress []struct {
					Ports []struct {
						Port int `yaml:"port"`
					} `yaml:"ports"`
				} `yaml:"ingress"`
			} `yaml:"spec"`
		}
		if err := yaml.Unmarshal([]byte(node.MustString()), &object); err != nil {
			t.Fatalf("parsing rendered resource: %v", err)
		}
		if object.Kind != "NetworkPolicy" || !strings.HasSuffix(object.Metadata.Name, "allow-metrics-traffic") {
			continue
		}
		if len(object.Spec.Ingress) == 0 || len(object.Spec.Ingress[0].Ports) == 0 {
			t.Fatal("rendered metrics NetworkPolicy has no ingress port")
		}
		if object.Spec.Ingress[0].Ports[0].Port != 8080 {
			t.Fatalf("rendered XKS metrics port = %d, want 8080", object.Spec.Ingress[0].Ports[0].Port)
		}
		return
	}

	t.Fatal("rendered XKS overlay did not contain the metrics NetworkPolicy")
}

// baseChartValues returns the Helm values the controller derives from a
// DataConnectService CR, shared by the chart rendering tests below.
func baseChartValues() map[string]any {
	return map[string]any{
		"namePrefix": "dch-",
		"images": map[string]any{
			"restService":   "test:rest",
			"flightService": "test:flight",
			"kubeRbacProxy": "test:proxy",
		},
		"restService": map[string]any{
			"replicas": 1,
			resourcesKey: map[string]any{
				requestsKey: map[string]any{cpuKey: "100m", memoryKey: memory256Mi},
				limitsKey:   map[string]any{cpuKey: "1", memoryKey: "512Mi"},
			},
			"env":          []any{},
			"envFrom":      []any{},
			"volumes":      []any{},
			"volumeMounts": []any{},
			"config": map[string]any{
				audiencesKey: []any{},
			},
		},
		"kubeRbacProxy": map[string]any{
			resourcesKey: map[string]any{
				requestsKey: map[string]any{cpuKey: "50m", memoryKey: "64Mi"},
				limitsKey:   map[string]any{cpuKey: "500m", memoryKey: memory256Mi},
			},
			audiencesKey: []any{},
		},
		"flightService": map[string]any{
			"name":     "default-flight",
			"replicas": 1,
			resourcesKey: map[string]any{
				requestsKey: map[string]any{cpuKey: "100m", memoryKey: memory256Mi},
				limitsKey:   map[string]any{cpuKey: "1", memoryKey: "512Mi"},
			},
			"env":          []any{},
			"envFrom":      []any{},
			"volumes":      []any{},
			"volumeMounts": []any{},
			"config": map[string]any{
				audiencesKey: []any{},
			},
		},
		"gateway": map[string]any{
			enabledKey: true,
			"parentRef": map[string]any{
				nameKey:     "odh-gateway",
				"namespace": defaultTenant,
			},
		},
		"trace": map[string]any{"endpoint": "", "insecure": "", "certificate": ""},
	}
}

func monitoringValues(enabled bool) map[string]any {
	return map[string]any{enabledKey: enabled, "scrapeInterval": "30s"}
}

func TestServiceMonitorOnlyWhenMonitoringEnabled(t *testing.T) {
	chartPath := operandChartPath(t)

	withoutMonitoring := maps.Clone(baseChartValues())
	withoutMonitoring["monitoring"] = monitoringValues(false)

	baseResources := renderChart(t, chartPath, withoutMonitoring)
	baseMonitors := filterByKind(baseResources, "ServiceMonitor")
	if len(baseMonitors) > 0 {
		t.Fatalf("chart without monitoring renders ServiceMonitor(s), want none")
	}

	withMonitoring := maps.Clone(baseChartValues())
	withMonitoring["monitoring"] = monitoringValues(true)

	overlayResources := renderChart(t, chartPath, withMonitoring)
	overlayMonitors := filterByKind(overlayResources, "ServiceMonitor")
	if len(overlayMonitors) != 1 {
		t.Fatalf("chart with monitoring renders %d ServiceMonitor(s), want 1", len(overlayMonitors))
	}

	deployments := filterByKind(overlayResources, kindDeployment)
	if len(deployments) != 2 {
		t.Fatalf("chart with monitoring renders %d Deployments, want 2", len(deployments))
	}
}

func TestRestServiceExposesMetricsPort(t *testing.T) {
	chartPath := operandChartPath(t)

	values := baseChartValues()
	values["monitoring"] = monitoringValues(false)

	resources := renderChart(t, chartPath, values)

	servicePortFound := false
	containerPortFound := false
	for _, obj := range resources {
		if obj.GetName() != "dch-rest-service" {
			continue
		}
		switch obj.GetKind() {
		case "Service":
			ports, _, _ := unstructured.NestedSlice(obj.Object, "spec", "ports")
			for _, p := range ports {
				port, _ := p.(map[string]any)
				if port[nameKey] == "metrics" {
					servicePortFound = true
				}
			}
		case kindDeployment:
			containers, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
			for _, c := range containers {
				container, _ := c.(map[string]any)
				if container[nameKey] != "rest-server" {
					continue
				}
				ports, _ := container["ports"].([]any)
				for _, p := range ports {
					port, _ := p.(map[string]any)
					if port[nameKey] == "metrics" {
						containerPortFound = true
					}
				}
			}
		}
	}

	if !servicePortFound {
		t.Error("rendered REST Service does not expose metrics port")
	}
	if !containerPortFound {
		t.Error("rendered REST Deployment does not declare metrics container port")
	}
}

func TestServiceMetricsPoliciesRestrictScrapers(t *testing.T) {
	chartPath := operandChartPath(t)

	values := baseChartValues()
	values["monitoring"] = monitoringValues(false)

	wanted := map[string]bool{
		"dch-rest-service":   false,
		"dch-default-flight": false,
	}
	for _, obj := range filterByKind(renderChart(t, chartPath, values), "NetworkPolicy") {
		var policy struct {
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Spec struct {
				Ingress []struct {
					From []struct {
						NamespaceSelector struct {
							MatchExpressions []struct {
								Key      string   `yaml:"key"`
								Operator string   `yaml:"operator"`
								Values   []string `yaml:"values"`
							} `yaml:"matchExpressions"`
						} `yaml:"namespaceSelector"`
					} `yaml:"from"`
					Ports []struct {
						Port int `yaml:"port"`
					} `yaml:"ports"`
				} `yaml:"ingress"`
			} `yaml:"spec"`
		}
		raw, err := yaml.Marshal(obj.Object)
		if err != nil {
			t.Fatalf("marshalling rendered NetworkPolicy: %v", err)
		}
		if err := yaml.Unmarshal(raw, &policy); err != nil {
			t.Fatalf("parsing rendered NetworkPolicy: %v", err)
		}
		if _, ok := wanted[policy.Metadata.Name]; !ok {
			continue
		}
		for _, ingress := range policy.Spec.Ingress {
			metricsPort := len(ingress.Ports) == 0
			for _, port := range ingress.Ports {
				if port.Port == 9090 {
					metricsPort = true
				}
			}
			if !metricsPort {
				continue
			}

			restricted := len(ingress.From) > 0
			for _, source := range ingress.From {
				if len(source.NamespaceSelector.MatchExpressions) != 1 {
					restricted = false
					break
				}
				expression := source.NamespaceSelector.MatchExpressions[0]
				if expression.Key != "kubernetes.io/metadata.name" ||
					expression.Operator != "In" ||
					!reflect.DeepEqual(expression.Values, []string{
						"openshift-monitoring",
						"openshift-user-workload-monitoring",
						"redhat-ods-monitoring",
						"opendatahub-monitoring",
					}) {
					restricted = false
					break
				}
			}
			if !restricted {
				t.Errorf("%s has an unrestricted ingress rule for port 9090", policy.Metadata.Name)
				continue
			}
			wanted[policy.Metadata.Name] = true
		}
	}

	for name, found := range wanted {
		if !found {
			t.Errorf("%s metrics policy does not restrict port 9090 to metrics namespaces", name)
		}
	}
}

func TestAuditEnvRendering(t *testing.T) {
	chartPath := operandChartPath(t)

	tests := []struct {
		name           string
		audit          map[string]any
		wantEnabled    string
		wantLogQueries string
	}{
		// The chart default (values.yaml) is enabled=true; AUDIT_ENABLED and
		// AUDIT_LOG_QUERIES are always rendered explicitly so envFrom
		// sources cannot override them.
		{name: "chart default enables audit logging", audit: nil, wantEnabled: envValueTrue, wantLogQueries: envValueFalse},
		{
			name:           "explicitly disabled",
			audit:          map[string]any{enabledKey: false, logQueriesKey: false},
			wantEnabled:    envValueFalse,
			wantLogQueries: envValueFalse,
		},
		{
			name:           "enabled only",
			audit:          map[string]any{enabledKey: true, logQueriesKey: false},
			wantEnabled:    envValueTrue,
			wantLogQueries: envValueFalse,
		},
		{
			name:           "query logging enabled",
			audit:          map[string]any{enabledKey: true, logQueriesKey: true},
			wantEnabled:    envValueTrue,
			wantLogQueries: envValueTrue,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := baseChartValues()
			if tt.audit != nil {
				values["audit"] = tt.audit
			}

			resources := renderChart(t, chartPath, values)
			for _, containerName := range []string{"rest-server", "flight-server"} {
				env := containerEnv(t, resources, containerName)
				if got := env["AUDIT_ENABLED"]; got != tt.wantEnabled {
					t.Errorf("%s AUDIT_ENABLED = %q, want %q", containerName, got, tt.wantEnabled)
				}
				if got := env["AUDIT_LOG_QUERIES"]; got != tt.wantLogQueries {
					t.Errorf("%s AUDIT_LOG_QUERIES = %q, want %q", containerName, got, tt.wantLogQueries)
				}
			}
		})
	}
}

func TestFlightConnectorSettingsRendering(t *testing.T) {
	chartPath := operandChartPath(t)

	values := baseChartValues()
	values["flightService"] = maps.Clone(values["flightService"].(map[string]any))
	values["flightService"].(map[string]any)["connectors"] = map[string]any{
		"uri": map[string]any{
			"enabled":                   true,
			"max_binary_response_bytes": int64(0),
			"allowed_origins":           []any{"https://data.example.com:443", "http://10.20.30.40:8080"},
			"allow_all_origins":         false,
		},
		"postgres": map[string]any{
			"enabled":                 false,
			"request_timeout_secs":    int64(0),
			"connection_timeout_secs": int64(30),
		},
	}

	resources := renderChart(t, chartPath, values)
	var config string
	for _, obj := range resources {
		if obj.GetKind() != "ConfigMap" || !strings.HasSuffix(obj.GetName(), "-config") {
			continue
		}
		if strings.Contains(obj.GetName(), "flight") {
			config, _, _ = unstructured.NestedString(obj.Object, "data", "config.toml")
		}
	}
	for _, want := range []string{
		`allowed_origins = ["https://data.example.com:443","http://10.20.30.40:8080"]`,
		"allow_all_origins = false",
		"max_binary_response_bytes = 0",
		"request_timeout_secs = 0",
		"connection_timeout_secs = 30",
	} {
		if !strings.Contains(config, want) {
			t.Errorf("flight config.toml does not contain %q", want)
		}
	}
}

func TestGlobalConnectionTypeTenantsRendering(t *testing.T) {
	chartPath := operandChartPath(t)

	tests := []struct {
		name    string
		tenants []any
		want    string
	}{
		{name: "chart default", tenants: nil, want: `tenant-ids = ["opendatahub"]`},
		{name: "controller override", tenants: []any{testNamespace}, want: `tenant-ids = ["test-ns"]`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := baseChartValues()
			if tt.tenants != nil {
				values["globalTenants"] = tt.tenants
			}

			resources := renderChart(t, chartPath, values)
			for _, wantName := range []string{"dch-rest-service-config", "dch-default-flight-config"} {
				found := false
				for _, obj := range resources {
					if obj.GetKind() != "ConfigMap" || obj.GetName() != wantName {
						continue
					}
					found = true
					config, _, _ := unstructured.NestedString(obj.Object, "data", "config.toml")
					if !strings.Contains(config, tt.want) {
						t.Errorf("%s config.toml does not contain %q", wantName, tt.want)
					}
				}
				if !found {
					t.Fatalf("ConfigMap %s not rendered", wantName)
				}
			}
		})
	}
}

// containerEnv returns the environment variables declared on the named
// container of the rendered chart, keyed by name.
func containerEnv(t *testing.T, resources []*unstructured.Unstructured, containerName string) map[string]string {
	t.Helper()
	for _, obj := range resources {
		if obj.GetKind() != kindDeployment {
			continue
		}
		containers, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
		for _, c := range containers {
			container, _ := c.(map[string]any)
			if container[nameKey] != containerName {
				continue
			}
			vars := map[string]string{}
			env, _ := container["env"].([]any)
			for _, e := range env {
				entry, _ := e.(map[string]any)
				if n, _ := entry[nameKey].(string); n != "" {
					vars[n], _ = entry["value"].(string)
				}
			}
			return vars
		}
	}
	t.Fatalf("container %q not found in rendered chart", containerName)
	return nil
}

func operandChartPath(t *testing.T) string {
	t.Helper()
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate manifest test")
	}
	chartPath := filepath.Join(filepath.Dir(filename), "..", "..", "..", "manifests", "charts", "data-connect-hub")
	return filepath.Clean(chartPath)
}

func renderChart(t *testing.T, chartPath string, values map[string]any) []*unstructured.Unstructured {
	t.Helper()
	c, err := loader.Load(chartPath)
	if err != nil {
		t.Fatalf("loading chart: %v", err)
	}
	releaseOpts := chartutil.ReleaseOptions{
		Name:      "dch",
		Namespace: testNamespace,
		IsInstall: true,
	}
	valuesToRender, err := chartutil.ToRenderValues(c, values, releaseOpts, nil)
	if err != nil {
		t.Fatalf("preparing values: %v", err)
	}
	rendered, err := engine.Render(c, valuesToRender)
	if err != nil {
		t.Fatalf("rendering: %v", err)
	}

	var objects []*unstructured.Unstructured
	for name, content := range rendered {
		if strings.HasSuffix(name, "_helpers.tpl") || strings.HasSuffix(name, "NOTES.txt") {
			continue
		}
		trimmed := strings.TrimSpace(content)
		if trimmed == "" {
			continue
		}
		decoder := k8syaml.NewYAMLToJSONDecoder(bytes.NewBufferString(trimmed))
		for {
			obj := &unstructured.Unstructured{}
			if err := decoder.Decode(&obj.Object); err != nil {
				if err == io.EOF {
					break
				}
				t.Fatalf("decoding %s: %v", name, err)
			}
			if obj.Object == nil {
				continue
			}
			objects = append(objects, obj)
		}
	}
	return objects
}

func filterByKind(resources []*unstructured.Unstructured, kind string) []*unstructured.Unstructured {
	var result []*unstructured.Unstructured
	for _, r := range resources {
		if r.GetKind() == kind {
			result = append(result, r)
		}
	}
	return result
}
