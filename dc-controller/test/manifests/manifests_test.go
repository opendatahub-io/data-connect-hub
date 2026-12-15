package manifests_test

import (
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/kustomize/api/krusty"
	"sigs.k8s.io/kustomize/kyaml/filesys"
	"sigs.k8s.io/kustomize/kyaml/kio"
	"sigs.k8s.io/yaml"
)

const (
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

// TestServiceMonitorOnlyInOpenShiftOverlay guards the split between the manifest
// roots the controller renders: base/ must stay applicable to any cluster, while
// the ServiceMonitor ships only in overlays/openshift.
func TestServiceMonitorOnlyInOpenShiftOverlay(t *testing.T) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate manifest test")
	}
	configRoot := filepath.Clean(filepath.Join(filepath.Dir(filename), "..", "..", "..", "config"))

	baseNames := renderKinds(t, filepath.Join(configRoot, "base"), "ServiceMonitor")
	if len(baseNames) > 0 {
		t.Fatalf("base renders ServiceMonitor(s) %v, want none", baseNames)
	}

	overlayNames := renderKinds(t, filepath.Join(configRoot, "overlays", "openshift"), "ServiceMonitor")
	if len(overlayNames) != 1 || overlayNames[0] != "dch-servicemonitor" {
		t.Fatalf("openshift overlay ServiceMonitors = %v, want [dch-servicemonitor]", overlayNames)
	}

	deployments := renderKinds(t, filepath.Join(configRoot, "overlays", "openshift"), kindDeployment)
	if len(deployments) != 2 {
		t.Fatalf("openshift overlay Deployments = %v, want the two inherited from base", deployments)
	}
}

func TestRestServiceExposesMetricsPort(t *testing.T) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate manifest test")
	}
	configRoot := filepath.Clean(filepath.Join(filepath.Dir(filename), "..", "..", "..", "config"))

	kustomizer := krusty.MakeKustomizer(krusty.MakeDefaultOptions())
	resMap, err := kustomizer.Run(filesys.MakeFsOnDisk(), filepath.Join(configRoot, "base"))
	if err != nil {
		t.Fatalf("rendering base manifests: %v", err)
	}
	rendered, err := resMap.AsYaml()
	if err != nil {
		t.Fatalf("serializing base manifests: %v", err)
	}
	nodes, err := (&kio.ByteReader{Reader: strings.NewReader(string(rendered))}).Read()
	if err != nil {
		t.Fatalf("parsing base manifests: %v", err)
	}

	servicePortFound := false
	containerPortFound := false
	const metricsPortName = "metrics"
	for _, node := range nodes {
		var object struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Spec struct {
				Ports []struct {
					Name       string `yaml:"name"`
					Port       int    `yaml:"port"`
					TargetPort string `yaml:"targetPort"`
				} `yaml:"ports"`
				Template struct {
					Spec struct {
						Containers []struct {
							Name  string `yaml:"name"`
							Ports []struct {
								Name          string `yaml:"name"`
								ContainerPort int    `yaml:"containerPort"`
							} `yaml:"ports"`
						} `yaml:"containers"`
					} `yaml:"spec"`
				} `yaml:"template"`
			} `yaml:"spec"`
		}
		if err := yaml.Unmarshal([]byte(node.MustString()), &object); err != nil {
			t.Fatalf("parsing rendered resource: %v", err)
		}
		if object.Metadata.Name != "dch-rest-service" {
			continue
		}

		switch object.Kind {
		case "Service":
			for _, port := range object.Spec.Ports {
				if port.Name == metricsPortName && port.Port == 9090 && port.TargetPort == metricsPortName {
					servicePortFound = true
				}
			}
		case kindDeployment:
			for _, container := range object.Spec.Template.Spec.Containers {
				if container.Name != "rest-server" {
					continue
				}
				for _, port := range container.Ports {
					if port.Name == metricsPortName && port.ContainerPort == 9090 {
						containerPortFound = true
					}
				}
			}
		}
	}

	if !servicePortFound {
		t.Error("rendered REST Service does not expose metrics port 9090")
	}
	if !containerPortFound {
		t.Error("rendered REST Deployment does not declare metrics container port 9090")
	}
}

func TestServiceMetricsPoliciesRestrictScrapers(t *testing.T) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate manifest test")
	}
	configRoot := filepath.Clean(filepath.Join(filepath.Dir(filename), "..", "..", "..", "config"))

	kustomizer := krusty.MakeKustomizer(krusty.MakeDefaultOptions())
	resMap, err := kustomizer.Run(filesys.MakeFsOnDisk(), filepath.Join(configRoot, "base"))
	if err != nil {
		t.Fatalf("rendering base manifests: %v", err)
	}
	rendered, err := resMap.AsYaml()
	if err != nil {
		t.Fatalf("serializing base manifests: %v", err)
	}
	nodes, err := (&kio.ByteReader{Reader: strings.NewReader(string(rendered))}).Read()
	if err != nil {
		t.Fatalf("parsing base manifests: %v", err)
	}

	wanted := map[string]bool{
		"dch-rest-service":   false,
		"dch-flight-service": false,
	}
	for _, node := range nodes {
		var object struct {
			Kind     string `yaml:"kind"`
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
		if err := yaml.Unmarshal([]byte(node.MustString()), &object); err != nil {
			t.Fatalf("parsing rendered resource: %v", err)
		}
		if object.Kind != "NetworkPolicy" {
			continue
		}
		if _, ok := wanted[object.Metadata.Name]; !ok {
			continue
		}
		for _, ingress := range object.Spec.Ingress {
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
				t.Errorf("%s has an unrestricted ingress rule for port 9090", object.Metadata.Name)
				continue
			}
			wanted[object.Metadata.Name] = true
		}
	}

	for name, found := range wanted {
		if !found {
			t.Errorf("%s metrics policy does not restrict port 9090 to metrics namespaces", name)
		}
	}
}

// renderKinds renders the kustomization at path and returns the names of every
// rendered resource of the given kind.
func renderKinds(t *testing.T, path, kind string) []string {
	t.Helper()

	kustomizer := krusty.MakeKustomizer(krusty.MakeDefaultOptions())
	resMap, err := kustomizer.Run(filesys.MakeFsOnDisk(), path)
	if err != nil {
		t.Fatalf("rendering %s: %v", path, err)
	}

	var names []string
	for _, res := range resMap.Resources() {
		if res.GetKind() == kind {
			names = append(names, res.GetName())
		}
	}
	return names
}
