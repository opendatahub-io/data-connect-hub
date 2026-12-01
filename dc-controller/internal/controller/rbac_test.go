package controller

import (
	"os"
	"path/filepath"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

func TestControllerCanManageInitialConnectionTypes(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var role rbacv1.ClusterRole
	if err := yaml.Unmarshal(data, &role); err != nil {
		t.Fatal(err)
	}
	requiredVerbs := map[string]bool{"create": false, "delete": false}
	for _, rule := range role.Rules {
		if len(rule.ResourceNames) != 0 {
			continue
		}
		for _, group := range rule.APIGroups {
			for _, resource := range rule.Resources {
				for _, verb := range rule.Verbs {
					if group == "dataconnecthub.opendatahub.io" && resource == "initdataconnectiontypes" {
						if _, ok := requiredVerbs[verb]; ok {
							requiredVerbs[verb] = true
						}
					}
				}
			}
		}
	}
	for verb, granted := range requiredVerbs {
		if !granted {
			t.Errorf("controller RBAC must allow %s on initdataconnectiontypes", verb)
		}
	}
}

func TestControllerDCSRBACOnlyGrantsRequiredMutations(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var role rbacv1.ClusterRole
	if err := yaml.Unmarshal(data, &role); err != nil {
		t.Fatal(err)
	}

	permissions := map[string]map[string]bool{}
	for _, rule := range role.Rules {
		if len(rule.ResourceNames) != 0 {
			continue
		}
		for _, group := range rule.APIGroups {
			if group != "dataconnecthub.opendatahub.io" {
				continue
			}
			for _, resource := range rule.Resources {
				if permissions[resource] == nil {
					permissions[resource] = map[string]bool{}
				}
				for _, verb := range rule.Verbs {
					permissions[resource][verb] = true
				}
			}
		}
	}

	for _, verb := range []string{"get", "list", "watch", "update"} {
		if !permissions["dataconnectservices"][verb] {
			t.Errorf("controller RBAC must allow %s on dataconnectservices", verb)
		}
	}
	for _, verb := range []string{"create", "patch", "delete"} {
		if permissions["dataconnectservices"][verb] {
			t.Errorf("controller RBAC must not allow %s on dataconnectservices", verb)
		}
	}

	if !permissions["dataconnectservices/status"]["update"] {
		t.Error("controller RBAC must allow update on dataconnectservices/status")
	}
	for _, verb := range []string{"get", "patch"} {
		if permissions["dataconnectservices/status"][verb] {
			t.Errorf("controller RBAC must not allow %s on dataconnectservices/status", verb)
		}
	}
	if !permissions["dataconnectservices/finalizers"]["update"] {
		t.Error("controller RBAC must allow update on dataconnectservices/finalizers")
	}
}
